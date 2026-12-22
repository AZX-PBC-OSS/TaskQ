"""Tests for taskq.web.admin: create_router factory function and related invariants."""

import asyncio
import contextlib
import os
import subprocess
import sys
import time
from collections.abc import AsyncGenerator, Callable, Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast
from uuid import UUID

import httpx
import pytest
import structlog.testing

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

import taskq.web.admin._factory as _factory_mod
from taskq import TaskQ
from taskq.constants import progress_channel
from taskq.settings import TaskQSettings
from taskq.web.admin import (
    ActorFirePolicy,
    ActorFirePolicyLike,
    AdminBundle,
    create_router,
    get_csrf_token,
    get_redis_client,
    project_actor_fire_policy,
    setup_admin_state,
    validate_csrf,
)
from taskq.web.admin._fleet_memo import FleetSnapshotMemo
from tests._sse_asgi import open_sse_stream, settled_sse_shutdown_watcher

from . import (
    RENDER_ONLY_SCRIPTS,
    CheckoutRecordingPool,
    StubBackend,
    StubPool,
    StubRecord,
    _StubPool,
)
from ._fixtures import legacy_wired_admin_app, postgres_backend_for_pool

pytestmark = [pytest.mark.fastapi]

# ── create_router returns APIRouter ────────────────────────────────────


def test_create_router_returns_api_router(stub_pool: _StubPool) -> None:
    """create_router returns an AdminBundle whose .router is a FastAPI APIRouter with a GET / route."""
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    assert hasattr(bundle.router, "routes")
    route_paths = [getattr(r, "path", None) for r in bundle.router.routes]  # pyright: ignore[reportUnknownVariableType]  # Why: APIRouter.routes is not fully typed; test inspects route shape.
    assert "/" in route_paths


# ── TaskQ client wiring at construction ─────────────────────────────────


def _unopened_client(schema: str = "taskq") -> TaskQ:
    """A real TaskQ client before ``open()``: only its schema is readable."""
    return TaskQ(pool=_StubPool(), schema=schema)  # type: ignore[arg-type]  # Why: any object stands in for a caller-owned pool at construction, the established convention.


def test_create_router_accepts_an_unopened_client_and_inherits_its_schema() -> None:
    """A host may construct the router before ``TaskQ.open()``: construction
    reads only ``client.schema``, which the assertion on the unopened client's
    live accessor below proves (it still raises)."""
    tq = _unopened_client(schema="embedder_schema")

    bundle = create_router(client=tq)

    assert bundle.schema == "embedder_schema"
    assert bundle.client is tq
    assert bundle.pg_pool is None, "the pool is resolved from the client per request"
    assert bundle.redis_client is None
    with pytest.raises(RuntimeError):
        _ = tq.pg_pool


def test_create_router_accepts_the_clients_own_schema() -> None:
    """Passing the schema the client already carries confirms the wiring
    rather than conflicting with it."""
    tq = _unopened_client(schema="embedder_schema")
    assert create_router(client=tq, schema="embedder_schema").schema == "embedder_schema"


def test_create_router_refuses_a_schema_the_client_disagrees_with() -> None:
    """Reading one schema and writing another is refused at construction."""
    tq = _unopened_client(schema="embedder_schema")
    with pytest.raises(ValueError, match="does not match the TaskQ client's schema"):
        create_router(client=tq, schema="other_schema")


@pytest.mark.parametrize(
    ("resource", "value"),
    [
        pytest.param("backend", StubBackend(), id="backend"),
        pytest.param("redis_client", object(), id="redis-client"),
    ],
)
def test_create_router_refuses_a_client_alongside_resources_it_owns(
    resource: str, value: Any
) -> None:
    """A client brings its own backend and Redis client: supplying one as well
    leaves two live resources competing for the same surface. A pool is not in
    that family: ``pg_pool=`` is the supported admin primary pool override."""
    with pytest.raises(ValueError, match=f"client= supplies its own {resource}"):
        create_router(client=_unopened_client(), **{resource: value})


# ── Dedicated pg_pool override alongside client= ───────────────


def test_create_router_accepts_a_pool_override_alongside_an_unopened_client() -> None:
    """``pg_pool=`` next to ``client=`` is the admin primary pool override, and
    construction still reads only ``client.schema``: the override is published
    as the bundle's pool without the client ever being opened."""
    tq = _unopened_client()
    render = _StubPool()

    bundle = create_router(client=tq, pg_pool=render)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.

    assert bundle.client is tq
    assert bundle.pg_pool is render
    with pytest.raises(RuntimeError):
        _ = tq.pg_pool


def test_a_stream_pool_matching_the_override_normalizes_to_shared_mode() -> None:
    """``stream_pool is pg_pool`` is shared mode whichever pool the host named
    as the primary, the client pairing's ``pg_pool=`` override included; a
    distinct stream pool stays dedicated."""
    tq = _unopened_client()
    render = _StubPool()
    dedicated = _StubPool()

    shared = create_router(client=tq, pg_pool=render, stream_pool=render)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pools.
    assert shared.stream_pool is None

    dedicated_bundle = create_router(client=tq, pg_pool=render, stream_pool=dedicated)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pools.
    assert dedicated_bundle.stream_pool is dedicated


# ── Dedicated stream pool wiring ──────────────────────────────────────


def test_a_distinct_stream_pool_is_kept_and_the_primary_pool_normalizes_to_shared() -> None:
    """A dedicated LISTEN pool is the bundle's own value; passing the primary
    pool as ``stream_pool`` is shared mode under another name and normalizes
    to ``None`` so the LISTEN budget reads one normalized value."""
    primary = _StubPool()
    dedicated = _StubPool()

    assert create_router(primary, stream_pool=dedicated).stream_pool is dedicated  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    assert create_router(primary, stream_pool=primary).stream_pool is None  # pyright: ignore[reportArgumentType]  # Why: same, plus the identity normalization under test.
    assert create_router(primary).stream_pool is None  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.


def test_a_dedicated_stream_pool_may_be_combined_with_a_client() -> None:
    """The client owns the primary pool; the stream pool is a separate,
    host-owned resource and is not one the client competes for."""
    tq = _unopened_client()
    dedicated = _StubPool()

    bundle = create_router(client=tq, stream_pool=dedicated)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.

    assert bundle.client is tq
    assert bundle.stream_pool is dedicated


def test_the_stream_pool_dependency_resolves_the_dedicated_pool_then_the_live_primary() -> None:
    """``get_stream_pool`` answers the host's dedicated pool when wired and the
    live primary pool otherwise — and follows a host swapping the dedicated
    pool, because it is resolved per call rather than captured."""
    from taskq.web.admin import get_stream_pool
    from taskq.web.admin._factory import has_dedicated_stream_pool

    primary = _StubPool()
    dedicated = _StubPool()
    replacement = _StubPool()
    app = FastAPI()
    setup_admin_state(app, create_router(primary, stream_pool=dedicated))  # pyright: ignore[reportArgumentType]  # Why: test duck-type pools throughout this test.
    request = Request(scope={"type": "http", "app": app})

    assert has_dedicated_stream_pool(request) is True
    assert get_stream_pool(request) is dedicated

    app.state.taskq_stream_pool = replacement
    assert get_stream_pool(request) is replacement

    app.state.taskq_stream_pool = None
    assert has_dedicated_stream_pool(request) is False
    assert get_stream_pool(request) is primary


def test_manual_stream_pool_wiring_uses_only_the_namespaced_key() -> None:
    """Manual wiring must use ``app.state.taskq_stream_pool``: both
    ``get_stream_pool`` and ``has_dedicated_stream_pool`` agree on it, and an
    un-namespaced ``app.state.stream_pool`` attribute belonging to a host app
    is never captured."""
    from taskq.web.admin import get_stream_pool
    from taskq.web.admin._factory import has_dedicated_stream_pool

    primary = _StubPool()
    host_unrelated = _StubPool()
    dedicated = _StubPool()

    app = FastAPI()
    app.state.pg_pool = primary
    app.state.stream_pool = host_unrelated
    request = Request(scope={"type": "http", "app": app})

    assert has_dedicated_stream_pool(request) is False
    assert get_stream_pool(request) is primary

    app.state.taskq_stream_pool = dedicated
    assert has_dedicated_stream_pool(request) is True
    assert get_stream_pool(request) is dedicated


def test_stream_pool_swapped_to_live_primary_identity_normalizes_to_shared_mode() -> None:
    """A host keeping ``app.state.taskq_stream_pool`` in step with a shared
    primary pool must never flip ``has_dedicated_stream_pool`` to True or
    double the shared LISTEN budget."""
    from taskq.web.admin import get_stream_pool
    from taskq.web.admin._factory import has_dedicated_stream_pool

    primary = _StubPool()
    replacement = _StubPool()

    app = FastAPI()
    bundle = create_router(primary)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    setup_admin_state(app, bundle)
    request = Request(scope={"type": "http", "app": app})

    # Host swaps primary and mirrors the same handle into taskq_stream_pool.
    app.state.taskq_pg_pool = replacement
    app.state.taskq_stream_pool = replacement
    assert has_dedicated_stream_pool(request) is False
    assert get_stream_pool(request) is replacement

    # Also applies under legacy manual wiring where pg_pool is the live primary.
    legacy_app = FastAPI()
    legacy_app.state.pg_pool = primary
    legacy_app.state.taskq_stream_pool = primary
    legacy_request = Request(scope={"type": "http", "app": legacy_app})
    assert has_dedicated_stream_pool(legacy_request) is False
    assert get_stream_pool(legacy_request) is primary


# ── Schema validation ──────────────────────────────────────────────────


def test_invalid_schema_raises_value_error(stub_pool: _StubPool) -> None:
    """Schema parameter validated against _IDENT_RE; rejects SQL-unsafe names."""
    with pytest.raises(ValueError, match="invalid schema identifier"):
        create_router(stub_pool, schema="; DROP TABLE jobs--")  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.


# ── Embedded-host auth rerouting options ────────────────────────────────
#
# ``login_url`` and ``home_url`` are what a refusal sends the caller to, so a
# value that is not a same-origin path is an open redirect aimed at the host's
# own users. Both are refused at construction time, before a request exists.


@pytest.mark.parametrize(
    ("option", "value"),
    [
        ("login_url", ""),
        ("login_url", "login"),
        ("login_url", "//idp.example/login"),
        ("login_url", "https://idp.example/login"),
        ("login_url", "/login?a=1#fragment"),
        ("login_url", "/lo\\gin"),
        ("login_url", "/log\nin"),
        ("login_url", "/log\x7fin"),
        ("login_url", "/../login"),
        ("login_url", "/admin/%2e%2e/login"),
        ("home_url", ""),
        ("home_url", "/%2e%2e/home"),
        ("home_url", "//idp.example/"),
        ("home_url", "http://idp.example/"),
        ("login_next_param", ""),
        ("login_next_param", "1next"),
        ("login_next_param", "next param"),
        ("login_next_param", "n" * 65),
    ],
)
def test_create_router_refuses_an_unsafe_auth_redirect_option(
    option: str, value: str, stub_pool: _StubPool
) -> None:
    """Every option but a single-slash same-origin path fails the host's startup."""
    with pytest.raises(ValueError, match=rf"invalid {option}"):
        create_router(stub_pool, **{option: value})  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool; the keyword is the parametrized option name.


@pytest.mark.parametrize(
    "login_url",
    ["/admin", "/admin/", "/%61dmin", "/admin/.", "/admin/%2e"],
)
def test_create_router_refuses_a_login_url_on_the_mount_root(
    login_url: str, stub_pool: _StubPool
) -> None:
    """A caller refused by the mount and sent to the mount is refused forever."""
    with pytest.raises(ValueError, match="targets the admin mount root"):
        create_router(stub_pool, base_path="/admin", login_url=login_url)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.


def test_create_router_refuses_a_root_mounted_login_url(stub_pool: _StubPool) -> None:
    """A root mount owns ``/``, so that is its root too."""
    with pytest.raises(ValueError, match="targets the admin mount root"):
        create_router(stub_pool, login_url="/")  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.


def test_create_router_refuses_a_login_url_that_already_carries_the_return_param(
    stub_pool: _StubPool,
) -> None:
    """Two ``next`` values would leave the login endpoint to pick one."""
    with pytest.raises(ValueError, match="already carries a 'next' query parameter"):
        create_router(stub_pool, login_url="/login?next=/&tenant=acme")  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.


def test_create_router_accepts_same_origin_auth_redirect_options(
    stub_pool: _StubPool,
) -> None:
    """Valid paths - query strings, the host's own login route under the mount
    prefix, a custom return-to parameter - reach the bundle unchanged."""
    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        stub_pool,
        base_path="/admin",
        login_url="/admin/login?tenant=acme",
        login_next_param="redirect_to",
        home_url="/",
    )

    assert bundle.login_url == "/admin/login?tenant=acme"
    assert bundle.login_next_param == "redirect_to"
    assert bundle.home_url == "/"


def test_auth_redirect_options_default_to_none_with_the_standard_return_param(
    stub_pool: _StubPool,
) -> None:
    """Defaulting to no escape hatch keeps a standalone mount rendering its own
    refusal page; the return-to parameter is named ``next``."""
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.

    assert (bundle.login_url, bundle.login_next_param, bundle.home_url) == (None, "next", None)


# ── GET / serves the Fleet console ─────────────────────────────────────


def test_root_serves_the_fleet_console(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """GET / renders the Fleet overview page instead of redirecting."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/", follow_redirects=False)  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 200  # pyright: ignore[reportUnknownVariableType]
    assert response.headers["content-type"].startswith("text/html")  # pyright: ignore[reportUnknownVariableType]
    assert "Fleet overview" in response.text  # pyright: ignore[reportUnknownVariableType]


def test_the_fleet_console_resolves_its_links_under_a_mount_prefix(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """Regression: the console is served at the mount root and its links stay
    inside the prefix.

    The standard deployment mounts the router at /admin. An absolute ``/queues``
    link would send the browser to /queues (404), not /admin/queues.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool, base_path="/admin")  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    client = TestClient(app)
    response = client.get("/admin/", follow_redirects=False)  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 200  # pyright: ignore[reportUnknownVariableType]
    assert "Fleet overview" in response.text  # pyright: ignore[reportUnknownVariableType]
    assert 'href="/admin/"' in response.text  # pyright: ignore[reportUnknownVariableType]
    assert 'href="/admin/queues"' in response.text  # pyright: ignore[reportUnknownVariableType]


# ── : Jinja2 Environment with autoescape and PackageLoader ──────


def test_jinja2_env_autoescape_and_package_loader(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """Jinja2 env has autoescape=True and PackageLoader."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    assert env.autoescape is True
    from jinja2 import PackageLoader

    assert isinstance(env.loader, PackageLoader)


# ── : poll_interval_ms injected as global ──────────────────────────


def test_poll_interval_ms_global_injected(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """env.globals['poll_interval_ms'] equals 2000 with default polling interval of 2.0s."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    assert bundle.templates.globals["poll_interval_ms"] == 2000


def test_poll_interval_ms_custom_value(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """env.globals['poll_interval_ms'] reflects TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS", "5.0")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    assert bundle.templates.globals["poll_interval_ms"] == 5000


# ── : auth_dependency applied as router-level Depends ──────────────


def test_auth_dependency_protects_dynamic_routes(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """When auth_dependency is provided, dynamic routes return 401 when it denies."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    from fastapi import HTTPException

    def deny_auth() -> None:
        raise HTTPException(status_code=401, detail="Unauthorized")

    client = make_app(auth_dependency=deny_auth)
    response = client.get("/", follow_redirects=False)  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 401  # pyright: ignore[reportUnknownVariableType]


def test_no_auth_dependency_routes_are_accessible(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """When auth_dependency is None, routes are accessible without auth."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/", follow_redirects=False)  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 200  # pyright: ignore[reportUnknownVariableType]


# ── Router-level dependency scope ───────────────────────────────────────
#
# The router's dependencies are attached after the static route and the opt-in
# bare-prefix redirect are registered, so static assets answer before the
# host's auth dependency and request caches (letting a 401/403 error page load
# its own stylesheet) and bare-prefix canonicalization runs without dynamic
# dependencies, while everything registered afterwards - custom host routes
# included - keeps them.


def test_the_router_exposes_the_static_route_directly(stub_pool: _StubPool) -> None:
    """The static route is a flat member of ``bundle.router.routes``."""
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    route_paths = [getattr(r, "path", None) for r in bundle.router.routes]  # pyright: ignore[reportUnknownVariableType]  # Why: APIRouter.routes is not fully typed.
    assert "/static/{path:path}" in route_paths


def test_static_assets_answer_before_auth_and_the_request_caches(
    make_app: Callable[..., Any],
) -> None:
    """A static asset must load on the 401 the error page itself is answering.

    The asset is the proof for both router-level dependencies: the denying auth
    dependency would answer 401, and the clock/pool refresh would check out a
    connection. The dynamic route below shows both are live in the same app, so
    the static result is an exemption rather than an app with nothing wired.
    """
    from fastapi import HTTPException

    pool = CheckoutRecordingPool()
    auth_calls: list[str] = []

    def deny_auth() -> None:
        auth_calls.append("auth")
        raise HTTPException(status_code=401, detail="Unauthorized")

    client = make_app(pool=pool, auth_dependency=deny_auth)

    for asset_path in ("/static/admin.css", "/static/chrome.js"):
        served = client.get(asset_path)
        assert served.status_code == 200, asset_path
        assert client.head(asset_path).status_code == 200, asset_path
        validator = {"If-None-Match": served.headers["etag"]}
        assert client.get(asset_path, headers=validator).status_code == 304
        assert client.head(asset_path, headers=validator).status_code == 304

    for asset_path in ("/static/no-such-asset.css", "/static/%2e%2e/admin/__init__.py"):
        assert client.get(asset_path).status_code == 404, asset_path
        assert client.head(asset_path).status_code == 404, asset_path

    assert pool.checkouts == 0, "a static asset must not check out a connection"
    assert auth_calls == [], "a static asset must not run the auth dependency"

    # The same dependency and the same recorded pool do serve a dynamic route.
    assert client.get("/queues").status_code == 401
    assert auth_calls == ["auth"]

    permitted = make_app(pool=pool)
    assert permitted.get("/queues").status_code == 200
    assert pool.checkouts > 0, "the checkout recorder is not vacuous"


def test_custom_routes_registered_after_create_router_keep_the_router_policy(
    stub_pool: _StubPool,
) -> None:
    """A host route added to ``bundle.router`` keeps auth, CSRF and framing.

    Registering after ``create_router()`` is the documented extension point,
    and by then the router's dependencies are attached: a custom route that
    quietly lost them would be an unauthenticated, unrefreshable hole in a
    surface the host believed was protected.
    """
    auth_calls: list[str] = []

    def allow_auth() -> None:
        auth_calls.append("auth")

    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        stub_pool, auth_dependency=allow_auth, base_path="/admin"
    )

    @bundle.router.get("/host-page")
    def host_page() -> dict[str, str]:
        return {"page": "host"}

    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")

    response = TestClient(app).get("/admin/host-page")

    assert response.status_code == 200
    assert response.json() == {"page": "host"}
    assert auth_calls == ["auth"]
    assert response.headers["x-frame-options"] == "DENY"
    assert response.headers["cache-control"] == "no-cache"
    assert any(
        line.startswith("taskq_csrf_token=") for line in response.headers.get_list("set-cookie")
    ), response.headers.get_list("set-cookie")


# ── : warning when no auth in non-dev environment ──────────────────


def test_warning_logged_when_no_auth_non_dev(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
    structlog_capture: list[dict[str, Any]],
) -> None:
    """WARNING with event name admin-ui-no-auth when no auth in production
    with admin_ui_require_auth explicitly set to false (opt-out path)."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")
    monkeypatch.setenv("TASKQ_ADMIN_UI_REQUIRE_AUTH", "false")
    # The admin factory mounts the progress router with the same absent
    # auth_dependency, so its fail-closed gate needs the same opt-out for
    # this unauthenticated-by-ingress shape to start at all.
    monkeypatch.setenv("TASKQ_PROGRESS_REQUIRE_AUTH", "false")
    create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    warning_events = [
        e
        for e in structlog_capture
        if e.get("event") == "admin-ui-no-auth" and e.get("log_level") == "warning"
    ]
    assert len(warning_events) >= 1


@pytest.mark.parametrize("env", ["dev", "development"])
def test_warning_logged_when_no_auth_in_dev(
    env: str,
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
    structlog_capture: list[dict[str, Any]],
) -> None:
    """WARNING fires in dev/development too.

    A dev-labeled process is the only configuration that actually serves an
    unauthenticated admin UI (non-dev either raises or has had the guard
    explicitly disabled), so it is the case that most needs the log line.
    This also surfaces a production deployment mislabeled as dev, which
    disables this check and the health/metrics token check at once.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", env)
    create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    admin_warnings = [
        e
        for e in structlog_capture
        if e.get("event") == "admin-ui-no-auth" and e.get("log_level") == "warning"
    ]
    assert len(admin_warnings) == 1
    assert admin_warnings[0].get("environment") == env
    detail = str(admin_warnings[0].get("detail", ""))
    assert "served with no authentication" in detail
    assert "TASKQ_HEALTH_REQUIRE_TOKEN" in detail


@pytest.mark.parametrize("env", ["dev", "development", "production", "staging", ""])
def test_no_warning_when_auth_dependency_present(
    env: str,
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
    structlog_capture: list[dict[str, Any]],
) -> None:
    """No WARNING on a correctly configured instance, in any environment.

    A warning that fires on an authenticated admin UI would be filtered out by
    operators and stop being a signal for the case that matters.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", env)

    def _auth() -> None:
        return None

    create_router(stub_pool, auth_dependency=_auth)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    admin_warnings = [e for e in structlog_capture if e.get("event") == "admin-ui-no-auth"]
    assert admin_warnings == []


@pytest.mark.parametrize(
    ("env", "raises"),
    [("dev", False), ("development", False), ("production", True), ("staging", True), ("", True)],
)
def test_startup_behaviour_unchanged_by_the_warning_move(
    env: str,
    raises: bool,
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
) -> None:
    """The raise was restructured only so the warning could sit outside the
    environment test; which environments start must not have changed."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", env)
    if raises:
        with pytest.raises(RuntimeError, match="requires auth_dependency"):
            create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    else:
        create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.


# ── Runtime import boundary ────────────────────────────────────────────


def test_importing_the_admin_package_pulls_in_no_worker_or_workflows_modules() -> None:
    """In a fresh interpreter, importing ``taskq.web.admin`` and its route
    modules must load none of ``taskq.worker``, ``taskq.workflows``, or
    ``taskq.client._taskq``.

    Measured at runtime without executing ``taskq/__init__.py`` (which eagerly
    re-exports ``TaskQ``): pre-seeding a bare ``taskq`` package shell pointing
    at the real package path keeps ``taskq.client._taskq`` genuinely absent
    before ``import taskq.web.admin``, so reintroducing any admin-to-client,
    admin-to-worker, or admin-to-workflows import immediately fails this guard.
    """
    script = (
        "import importlib, importlib.util, pkgutil, sys, types\n"
        "spec = importlib.util.find_spec('taskq')\n"
        "assert spec is not None and spec.submodule_search_locations is not None\n"
        "pkg = types.ModuleType('taskq')\n"
        "pkg.__path__ = list(spec.submodule_search_locations)\n"
        "pkg.__package__ = 'taskq'\n"
        "pkg.__spec__ = spec\n"
        "sys.modules['taskq'] = pkg\n"
        "forbidden = ('taskq.worker', 'taskq.workflows', 'taskq.client._taskq')\n"
        "preloaded = [m for m in forbidden if m in sys.modules]\n"
        "assert not preloaded, f'preloaded before admin import: {preloaded}'\n"
        "import taskq.web.admin as admin_pkg\n"
        "for info in pkgutil.iter_modules(admin_pkg.__path__):\n"
        "    if not info.name.startswith('_'):\n"
        "        importlib.import_module(f'taskq.web.admin.{info.name}')\n"
        "loaded = [m for m in forbidden if m in sys.modules]\n"
        "assert not loaded, f'admin package loaded forbidden modules: {loaded}'\n"
    )
    src_dir = str(Path(__file__).resolve().parents[2] / "src")
    env = os.environ.copy()
    existing_pythonpath = env.get("PYTHONPATH")
    env["PYTHONPATH"] = (
        f"{src_dir}{os.pathsep}{existing_pythonpath}" if existing_pythonpath else src_dir
    )
    result = subprocess.run(  # noqa: S603  # Why: fixed argv running a hardcoded introspection script; no untrusted input.
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=120,
        env=env,
    )
    assert result.returncode == 0, f"the admin import boundary broke: {result.stderr}"


# ── Public surface preserved ──────────────────────────────────────────


def test_public_surface_create_router() -> None:
    """from taskq.web.admin import create_router works after package refactor."""
    assert callable(create_router)


def test_public_surface_admin_bundle() -> None:
    """from taskq.web.admin import AdminBundle works after package refactor."""
    assert AdminBundle is not None


def test_public_surface_setup_admin_state() -> None:
    """from taskq.web.admin import setup_admin_state works after package refactor."""
    assert callable(setup_admin_state)


def test_public_surface_get_stream_pool() -> None:
    """from taskq.web.admin import get_stream_pool works: the dependency a
    host's own LISTEN-backed route takes to share the admin's stream pool."""
    import taskq.web.admin as admin
    from taskq.web.admin import get_stream_pool

    assert callable(get_stream_pool)
    assert "get_stream_pool" in admin.__all__


def test_public_surface_get_csrf_token() -> None:
    """from taskq.web.admin import get_csrf_token works: the dependency a
    host's custom form route takes to render the synchronizer token the
    admin's route class minted, without reaching into ``_factory``."""
    import taskq.web.admin as admin

    assert callable(get_csrf_token)
    assert "get_csrf_token" in admin.__all__


def test_public_surface_validate_csrf() -> None:
    """from taskq.web.admin import validate_csrf works: the dependency a
    host's custom POST route declares to enforce the CSRF boundary, without
    reaching into ``_factory``."""
    import taskq.web.admin as admin

    assert callable(validate_csrf)
    assert "validate_csrf" in admin.__all__


def test_public_surface_actor_fire_policy() -> None:
    """from taskq.web.admin import ActorFirePolicy works: the full fire
    policy a host projects from its actor declarations and hands
    ``create_router(actor_fire_policies=...)``."""
    assert ActorFirePolicy is not None


def test_public_surface_project_actor_fire_policy() -> None:
    """from taskq.web.admin import project_actor_fire_policy works: the
    canonical projection from a registered actor to its policy."""
    assert callable(project_actor_fire_policy)


def test_public_surface_actor_fire_policy_like() -> None:
    """from taskq.web.admin import ActorFirePolicyLike works: the
    structural contract legacy host policy objects satisfy."""
    assert ActorFirePolicyLike is not None


# ── _time_ago filter ────────────────────────────────────────────────────


def _render_time_ago(ts: Any) -> str:
    """The ``time_ago`` filter as an admin page renders it.

    The filter is bound to one app's measured database clock offset; this is
    that call for an app that has measured no skew, so the cases below cover
    the formatting rather than the measurement.
    """
    from taskq.web.admin._factory import _DbClockOffset, _time_ago

    return _time_ago(ts, _DbClockOffset())


def test_time_ago_none_returns_dash() -> None:
    """_time_ago returns '—' for None."""
    assert _render_time_ago(None) == "—"


def test_time_ago_empty_string_returns_dash() -> None:
    """_time_ago returns '—' for empty string."""
    assert _render_time_ago("") == "—"


def test_time_ago_iso_string_returns_humanized() -> None:
    """_time_ago returns a humanized string for an ISO datetime string."""
    from datetime import UTC, datetime

    past = (datetime.now(UTC) - timedelta(hours=2)).isoformat()
    result = _render_time_ago(past)
    assert isinstance(result, str)
    assert result != "—"


def test_time_ago_datetime_returns_humanized() -> None:
    """_time_ago returns a humanized string for a datetime object."""
    from datetime import UTC, datetime

    past = datetime.now(UTC) - timedelta(hours=2)
    result = _render_time_ago(past)
    assert isinstance(result, str)
    assert result != "—"


def test_time_ago_naive_datetime_adds_utc() -> None:
    """_time_ago handles naive datetimes by adding UTC."""
    from datetime import datetime

    past = datetime(2020, 1, 1)  # noqa: DTZ001  # Why: a naive datetime is the input _time_ago must treat as UTC.
    result = _render_time_ago(past)
    assert isinstance(result, str)
    assert result != "—"


def test_time_ago_renders_a_non_timestamp_verbatim() -> None:
    """The filter reads a timestamp. Anything else - a number included - is
    stringified rather than reinterpreted: no template passes a number, and
    "an int means seconds of age" is not readable from the filter's name."""
    assert _render_time_ago(42) == "42"
    assert _render_time_ago(True) == "True"


def test_time_ago_invalid_string_falls_back() -> None:
    """_time_ago returns the raw string on parse failure."""
    assert _render_time_ago("not-a-date") == "not-a-date"


def test_each_bundle_ages_rows_from_its_own_measured_clock_offset(
    stub_pool: _StubPool,
) -> None:
    """Two bundles in one process render ages from their own offset.

    The ``time_ago`` filter a bundle installs reads the offset that bundle
    measured, so skewing one app's measured database clock cannot move the
    ages another app in the same process renders.
    """
    from datetime import UTC, datetime

    # Why the cast: jinja2 annotates Environment.filters as a union of its
    # builtin filter signatures, while every entry is a callable the
    # environment invokes with the piped value.
    ahead = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    aligned = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: as above.
    assert ahead.db_clock_offset is not aligned.db_clock_offset
    ahead.db_clock_offset.seconds = 300.0

    render_ahead = cast("Callable[[Any], str]", ahead.templates.filters["time_ago"])
    render_aligned = cast("Callable[[Any], str]", aligned.templates.filters["time_ago"])
    written = datetime.now(UTC) - timedelta(seconds=5)
    assert "minute" not in render_aligned(written)
    assert "5 minutes ago" in render_ahead(written)


# ── _iso_attr filter ────────────────────────────────────────────────────


def test_iso_attr_none_returns_empty() -> None:
    """_iso_attr returns '' for None."""
    from taskq.web.admin._factory import _iso_attr

    assert _iso_attr(None) == ""


def test_iso_attr_datetime_returns_isoformat() -> None:
    """_iso_attr returns isoformat for a datetime."""
    from datetime import UTC, datetime

    from taskq.web.admin._factory import _iso_attr

    dt = datetime(2025, 1, 1, tzinfo=UTC)
    assert _iso_attr(dt) == dt.isoformat()


def test_iso_attr_string_returns_string() -> None:
    """_iso_attr returns the string as-is."""
    from taskq.web.admin._factory import _iso_attr

    assert _iso_attr("2025-01-01T00:00:00+00:00") == "2025-01-01T00:00:00+00:00"


def test_iso_attr_int_returns_str() -> None:
    """_iso_attr returns str(value) for other types."""
    from taskq.web.admin._factory import _iso_attr

    assert _iso_attr(42) == "42"


# ── GZipStaticOnly middleware ───────────────────────────────────────────


async def test_gzip_static_only_bypasses_non_static() -> None:
    """GZipStaticOnly calls the wrapped app directly for non-static paths."""
    from taskq.web.admin._factory import GZipStaticOnly

    called_directly: list[str] = []

    class _FakeApp:
        async def __call__(self, scope: dict[str, object], receive: object, send: object) -> None:
            called_directly.append(str(scope.get("path", "")))

    middleware = GZipStaticOnly(_FakeApp())  # pyright: ignore[reportArgumentType]
    await middleware({"type": "http", "path": "/jobs"}, None, None)
    assert called_directly == ["/jobs"]


async def test_clock_offset_probe_failure_is_reported_and_backed_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failing clock probe keeps the previous offset and backs off for a
    TTL - and says so: every relative age on every page is rendered against
    that offset, so a probe that keeps failing must be visible in the logs
    rather than silently skewing what the operator reads."""
    import taskq.web.admin._factory as factory

    class _DeadPool:
        def acquire(self, *, timeout: float | None = None) -> object:
            raise ConnectionError("pool is closed")

    offset = factory._DbClockOffset(seconds=12.0)
    with structlog.testing.capture_logs() as logs:
        await factory.refresh_db_clock_offset(offset, _DeadPool())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        await factory.refresh_db_clock_offset(offset, _DeadPool())  # pyright: ignore[reportArgumentType]  # Why: inside the back-off window: no second probe.

    entries = [log for log in logs if log["event"] == "admin-clock-offset-probe-failed"]
    assert len(entries) == 1
    assert entries[0]["log_level"] == "warning"
    assert entries[0]["error_type"] == "ConnectionError"
    assert entries[0]["kept_offset_seconds"] == 12.0, (
        "the app keeps its own last measurement while the probe backs off"
    )
    assert offset.expires_at > 0


async def test_stalled_clock_offset_probe_times_out_bounds_statement_and_prevents_stampede(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stalled clock probe uses a short READ ONLY transaction with a local
    statement_timeout and an outer deadline, keeps the previous offset, and
    advances the back-off window before awaiting so concurrent and follow-up
    requests do not stampede additional pool slots."""
    import taskq.web.admin._factory as factory
    from taskq.web.admin._bounded_read import _SET_STATEMENT_TIMEOUT

    monkeypatch.setattr(factory, "_CLOCK_PROBE_DEADLINE_S", 0.02)

    entered_probe = asyncio.Event()
    never = asyncio.Event()
    readonly_flags: list[bool] = []
    executed_bounds: list[tuple[str, tuple[object, ...]]] = []
    acquires = 0

    class _Tx:
        def __init__(self, readonly: bool) -> None:
            self._readonly = readonly

        async def __aenter__(self) -> None:
            readonly_flags.append(self._readonly)

        async def __aexit__(self, *_: object) -> None:
            return None

    class _StallingConn:
        def transaction(self, *, readonly: bool = False, **_kwargs: object) -> _Tx:
            return _Tx(readonly)

        async def execute(self, sql: str, *args: object) -> str:
            executed_bounds.append((sql, args))
            return "SELECT 1"

        async def fetchval(self, sql: str, *args: object) -> datetime:
            assert sql == "SELECT clock_timestamp()"
            entered_probe.set()
            await never.wait()
            return datetime.now(UTC)

    class _StallingPool:
        @asynccontextmanager
        async def acquire(self) -> AsyncGenerator[_StallingConn]:
            nonlocal acquires
            acquires += 1
            yield _StallingConn()

    offset = factory._DbClockOffset(seconds=12.0)
    pool = _StallingPool()
    with structlog.testing.capture_logs() as logs:
        first = asyncio.create_task(
            factory.refresh_db_clock_offset(offset, pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        )
        await entered_probe.wait()
        # A concurrent request while the first probe is stalled must reuse the
        # cached offset immediately instead of opening another pool slot.
        await factory.refresh_db_clock_offset(offset, pool)  # pyright: ignore[reportArgumentType]
        await first
        # And a request right after the timeout stays inside the back-off TTL.
        await factory.refresh_db_clock_offset(offset, pool)  # pyright: ignore[reportArgumentType]

    assert acquires == 1, "concurrent and post-timeout requests must not stampede pool slots"
    assert readonly_flags == [True], "clock probe must run inside a READ ONLY transaction"
    assert executed_bounds == [(_SET_STATEMENT_TIMEOUT, (factory._CLOCK_PROBE_STATEMENT_TIMEOUT,))]
    assert offset.seconds == 12.0, "a timed-out probe must keep its previous offset"
    assert offset.expires_at > time.monotonic()
    entries = [log for log in logs if log["event"] == "admin-clock-offset-probe-failed"]
    assert len(entries) == 1
    assert entries[0]["log_level"] == "warning"
    assert entries[0]["error_type"] == "TimeoutError"
    assert entries[0]["kept_offset_seconds"] == 12.0


# ── the router-level cache dependency ──────────────────────────────


def _clock_offset_probe_app(stub_pool: _StubPool, offset: Any) -> Any:
    """A minimal app whose /probe route carries the real router-level cache
    dependency exactly as ``create_router`` installs it, so the method gate is
    tested through the request path."""
    from fastapi import APIRouter, Depends, FastAPI

    app = FastAPI()
    app.state.pg_pool = stub_pool
    app.state.settings = TaskQSettings()
    caches = _factory_mod._app_caches_dependency(  # pyright: ignore[reportPrivateUsage]  # Why: the dependency factory is the seam the router installs.
        offset,
        _factory_mod._RedisHealthCache(),  # pyright: ignore[reportPrivateUsage]  # Why: as above.
        FleetSnapshotMemo(clock=time.monotonic),
        True,
    )
    router = APIRouter(dependencies=[Depends(caches)])

    @router.api_route("/probe", methods=["GET", "HEAD", "POST"])
    async def probe() -> dict[str, bool]:
        return {"ok": True}

    app.include_router(router)
    return app


def test_refresh_clock_offset_probes_on_read_methods(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """GET and HEAD refresh the DB clock offset: those responses render
    ``time_ago`` ages against it."""
    probes: list[str] = []

    async def spy_probe(_offset: Any, _pool: Any) -> None:
        probes.append("probe")

    monkeypatch.setattr(_factory_mod, "refresh_db_clock_offset", spy_probe)
    client = TestClient(
        _clock_offset_probe_app(stub_pool, _factory_mod._DbClockOffset())  # pyright: ignore[reportPrivateUsage]  # Why: the cache instance this app owns.
    )

    assert client.get("/probe").status_code == 200
    assert client.head("/probe").status_code == 200
    assert len(probes) == 2, "both read methods must refresh the offset"


def test_refresh_clock_offset_skips_post(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """A POST never probes through the router dependency: each route's own
    validation stays ahead of every database checkout, and the two
    HTML-returning DLQ bulk POST routes refresh the offset explicitly at
    their render site instead."""
    probes: list[str] = []

    async def spy_probe(_offset: Any, _pool: Any) -> None:
        probes.append("probe")

    monkeypatch.setattr(_factory_mod, "refresh_db_clock_offset", spy_probe)
    client = TestClient(
        _clock_offset_probe_app(stub_pool, _factory_mod._DbClockOffset())  # pyright: ignore[reportPrivateUsage]  # Why: the cache instance this app owns.
    )

    assert client.post("/probe").status_code == 200
    assert probes == [], "a POST must not check out a connection for the clock probe"


# ── SSE session re-check derivation ─────────────────────────────────


def test_create_router_warns_once_when_auth_dependency_lacks_verifier(
    stub_pool: _StubPool,
    structlog_capture: list[dict[str, Any]],
) -> None:
    """A third-party auth dependency (one built outside taskq, carrying no
    ``session_verifier`` attribute) cannot silently lose the SSE re-check.

    The fallback is honest on both ends: ``bundle.session_verifier`` is None
    (streams authenticate once -- we cannot safely re-invoke a dependency
    that may need FastAPI DI) and a one-per-router startup warning fires.
    Cardinality pinned: exactly one warning per create_router call, not one
    per request.
    """

    async def third_party_dep(request: Any) -> dict[str, str]:
        # Realistic host shape: a plain closure over di, no session_verifier.
        return {"sub": "ops"}

    bundle = create_router(stub_pool, auth_dependency=third_party_dep)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    warnings = [e for e in structlog_capture if e.get("event") == "admin-sse-no-session-verifier"]
    assert len(warnings) == 1, (
        f"expected exactly one per-router startup warning, got {len(warnings)}"
    )
    assert bundle.session_verifier is None, (
        "the fallback must be NO verifier, never a best-effort call into a "
        "dependency that was not built for re-invocation"
    )


def test_create_router_does_not_warn_for_taskq_auth_dependencies(
    stub_pool: _StubPool,
    structlog_capture: list[dict[str, Any]],
) -> None:
    """create_auth_dependency attaches the attribute; the factory derives the
    verifier from it silently."""
    pytest.importorskip("itsdangerous")

    from taskq.web.admin.auth._session import SessionManager, create_auth_dependency

    dep = create_auth_dependency(SessionManager(secret="test-secret-key-32bytes-long!!"))
    bundle = create_router(stub_pool, auth_dependency=dep)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    warnings = [e for e in structlog_capture if e.get("event") == "admin-sse-no-session-verifier"]
    assert warnings == []
    assert bundle.session_verifier is not None


# ── admin-ui-no-actor-fire-policies startup warning ─────────────────────


def test_create_router_warns_when_a_backend_enables_run_now_without_fire_policies(
    stub_pool: _StubPool,
    structlog_capture: list[dict[str, Any]],
) -> None:
    """A backend-enabled router without actor fire policies is the one
    deployment where run-now is actually reachable yet its fires cannot see
    the code declaration: a structured startup warning names the gap and the
    projection remedy once per router, never per request, without claiming
    the stored priority and tags are missing too. Two routers must not
    suppress each other's disclosure."""
    first = create_router(stub_pool, backend=StubBackend())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    second = create_router(stub_pool, backend=StubBackend())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.

    warnings = [e for e in structlog_capture if e.get("event") == "admin-ui-no-actor-fire-policies"]
    assert len(warnings) == 2, (
        "each backend-enabled router must disclose its own missing mapping; "
        f"got {len(warnings)} warnings ({[e.get('event') for e in structlog_capture]})"
    )
    assert all("project_actor_fire_policy" in str(e.get("remedy", "")) for e in warnings)
    assert all(
        "priority and tags still come from the stored row" in str(e.get("detail", ""))
        for e in warnings
    )
    assert first.actor_fire_policies is None
    assert second.actor_fire_policies is None


def test_create_router_does_not_warn_without_a_backend(
    stub_pool: _StubPool,
    structlog_capture: list[dict[str, Any]],
) -> None:
    """No Backend means run-now is unreachable (the mutation routes answer
    503, the schedules page hides the button), so a read-only or standalone
    ``taskq ui serve`` mount has no gap to disclose."""
    create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.

    warnings = [e for e in structlog_capture if e.get("event") == "admin-ui-no-actor-fire-policies"]
    assert warnings == []


def test_deferred_backend_wiring_warns_at_readiness_without_fire_policies(
    stub_pool: _StubPool,
    structlog_capture: list[dict[str, Any]],
) -> None:
    """A backend first bound at readiness enables the same run-now residual as
    an eager backend, so it produces the same one-per-bundle disclosure."""
    app = FastAPI()
    bundle = create_router()
    assert not [e for e in structlog_capture if e.get("event") == "admin-ui-no-actor-fire-policies"]

    setup_admin_state(app, bundle, pg_pool=stub_pool, backend=StubBackend())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    setup_admin_state(app, bundle)

    warnings = [e for e in structlog_capture if e.get("event") == "admin-ui-no-actor-fire-policies"]
    assert len(warnings) == 1


async def test_client_wiring_warns_at_readiness_without_fire_policies(
    structlog_capture: list[dict[str, Any]],
) -> None:
    """A TaskQ client brings a backend that construction must not read; the
    readiness boundary discloses the missing policies once it is open."""
    tq = _unopened_client()
    await tq.open()
    try:
        app = FastAPI()
        bundle = create_router(client=tq)
        assert not [
            e for e in structlog_capture if e.get("event") == "admin-ui-no-actor-fire-policies"
        ]

        setup_admin_state(app, bundle)
        setup_admin_state(app, bundle)
    finally:
        await tq.close()

    warnings = [e for e in structlog_capture if e.get("event") == "admin-ui-no-actor-fire-policies"]
    assert len(warnings) == 1


@pytest.mark.parametrize(
    "actor_fire_policies",
    [
        pytest.param({}, id="explicitly-empty-mapping"),
        pytest.param({"cleanup": ActorFirePolicy(singleton=True)}, id="projected-mapping"),
    ],
)
def test_create_router_does_not_warn_when_fire_policies_are_supplied(
    stub_pool: _StubPool,
    structlog_capture: list[dict[str, Any]],
    actor_fire_policies: dict[str, ActorFirePolicy],
) -> None:
    """Supplying a mapping, even an explicitly empty one, is distinct from
    omitting it: the startup warning belongs to the ``None`` case, while the
    run-now path discloses any actor missing from an empty mapping."""
    create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        stub_pool,
        backend=StubBackend(),
        actor_fire_policies=actor_fire_policies,
    )

    warnings = [e for e in structlog_capture if e.get("event") == "admin-ui-no-actor-fire-policies"]
    assert warnings == []


# ── Programmatic settings ──────────────────────────────────────────────
#
# ``create_router(settings=...)`` accepts a loaded TaskQSettings, a mapping of
# settings field names, or None (the environment cascade). The resolved
# instance - not a conflicting ambient environment - owns the auth gate, the
# template's polling interval, the cookie/framing policy, and the schema, and
# the same instance is what the nested progress router this factory mounts
# enforces. Every case states its own settings, so none of them depends on the
# ambient ``TASKQ_*`` shell the suite happens to run in.


def _loaded_settings(**env_values: str) -> TaskQSettings:
    """A loaded settings instance for a dev-labelled host, stated here."""
    return TaskQSettings.load_from_dict({"TASKQ_ENVIRONMENT": "dev", **env_values})


def test_injected_non_dev_settings_fail_closed_over_an_ambient_dev_environment(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """The injected instance decides the auth gate: a production-labelled
    instance refuses an unauthenticated admin UI even though the process
    environment says dev."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    with pytest.raises(RuntimeError, match="admin UI requires auth_dependency"):
        create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
            stub_pool, settings=TaskQSettings.load_from_dict({"TASKQ_ENVIRONMENT": "production"})
        )


def test_injected_auth_refusal_remedy_names_the_router_settings(
    stub_pool: _StubPool,
) -> None:
    """The remedy must target the injected instance: changing the ambient
    variable cannot relax a gate that deliberately ignores that variable."""
    settings = TaskQSettings.load_from_dict({"TASKQ_ENVIRONMENT": "production"})

    with pytest.raises(RuntimeError, match="admin UI requires auth_dependency") as exc_info:
        create_router(stub_pool, settings=settings)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.

    assert "when loading the router settings" in str(exc_info.value)


def test_injected_dev_settings_serve_over_an_ambient_production_environment(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
    structlog_capture: list[dict[str, Any]],
) -> None:
    """A dev-labelled injected instance serves with a warning even though the
    process environment says production - and so does the nested progress
    router, which would otherwise load that production environment and raise
    before the admin mount existed."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")

    create_router(stub_pool, settings=_loaded_settings())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.

    admin_warnings = [e for e in structlog_capture if e.get("event") == "admin-ui-no-auth"]
    progress_warnings = [
        e for e in structlog_capture if e.get("event") == "progress-router-no-auth"
    ]
    assert [w["environment"] for w in admin_warnings] == ["dev"]
    assert [w["environment"] for w in progress_warnings] == ["dev"]
    assert "when loading the router settings" in admin_warnings[0]["detail"]


@pytest.mark.parametrize(
    ("injected_require_auth", "ambient_require_auth", "expected_error"),
    [
        pytest.param("false", "true", False, id="injected_suppression_wins"),
        pytest.param("true", "false", True, id="injected_requirement_wins"),
    ],
)
def test_injected_admin_auth_requirement_ignores_the_ambient_requirement(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
    injected_require_auth: str,
    ambient_require_auth: str,
    expected_error: bool,
) -> None:
    """The injected requirement owns the admin gate in both directions."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")
    monkeypatch.setenv("TASKQ_ADMIN_UI_REQUIRE_AUTH", ambient_require_auth)
    # Keep the nested router permissive on both sides so only the admin gate decides.
    monkeypatch.setenv("TASKQ_PROGRESS_REQUIRE_AUTH", "false")
    settings = TaskQSettings.load_from_dict(
        {
            "TASKQ_ENVIRONMENT": "production",
            "TASKQ_ADMIN_UI_REQUIRE_AUTH": injected_require_auth,
            "TASKQ_PROGRESS_REQUIRE_AUTH": "false",
        }
    )

    if expected_error:
        with pytest.raises(RuntimeError, match="admin UI requires auth_dependency"):
            create_router(stub_pool, settings=settings)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        return

    bundle = create_router(stub_pool, settings=settings)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    assert bundle.settings is settings


def test_injected_settings_are_the_single_instance_the_admin_publishes(
    stub_pool: _StubPool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One instance: the bundle's, the published ``app.state`` value, the one
    the templates render from, and the only settings the factory consults.

    The ambient environment is made unloadable (a non-numeric acquire bound),
    so a factory that fell back to the cascade would raise rather than quietly
    serving from an environment nobody stated.
    """
    injected = _loaded_settings(TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS="7.5")
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "not-a-number")

    bundle = create_router(stub_pool, settings=injected)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    app = FastAPI()
    setup_admin_state(app, bundle)

    assert bundle.settings is injected
    assert app.state.taskq_settings is injected
    assert bundle.templates.globals["poll_interval_ms"] == 7500


class _ProgressPubSub:
    """redis-py PubSub double for the nested progress bridge.

    Records the subscribed channel and fires ``subscribed``, so a test can
    observe that a stream holds its admission permit before driving the next
    request against the same mount. ``get_message`` blocks for the caller's own
    bound, as a real broker read does, so a served stream suspends instead of
    spinning the event loop while it holds its slot.
    """

    def __init__(self) -> None:
        self.subscribed_channels: list[str | bytes] = []
        self.subscribed = asyncio.Event()
        # Never set: this double publishes no progress events, so a read waits
        # out the caller's own bound exactly as a broker read with nothing to
        # deliver does.
        self._no_message = asyncio.Event()

    async def subscribe(self, channel: str | bytes) -> None:
        self.subscribed_channels.append(channel)
        self.subscribed.set()

    async def get_message(
        self,
        *,
        ignore_subscribe_messages: bool = True,
        timeout: float = 0,  # noqa: ASYNC109  # Why: mirrors redis-py PubSub.get_message's signature.
    ) -> dict[str, Any] | None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._no_message.wait(), timeout=timeout)
        return None

    async def unsubscribe(self, channel: str | bytes) -> None:
        return None

    async def aclose(self) -> None:
        return None


class _ProgressRedis:
    """Redis client double whose ``pubsub()`` answers one ``_ProgressPubSub``."""

    def __init__(self) -> None:
        self.pubsub_instance = _ProgressPubSub()

    def pubsub(self) -> _ProgressPubSub:
        return self.pubsub_instance


class _TimeoutRecordingPool(StubPool):
    """A render-capable pool that records every bounded checkout timeout."""

    def __init__(self, *, progress_seq: int = 1) -> None:
        super().__init__(
            scripts={
                **RENDER_ONLY_SCRIPTS,
                "SELECT progress_state, progress_seq, status": [
                    {
                        "status": "running",
                        "progress_seq": progress_seq,
                        "progress_state": {"step": progress_seq},
                    }
                ],
            }
        )
        self.acquire_timeouts: list[float | None] = []

    def acquire(self, *, timeout: float | None = None) -> Any:
        self.acquire_timeouts.append(timeout)
        return super().acquire(timeout=timeout)


_PROGRESS_JOB_ID = UUID("00000000-0000-0000-0000-000000000001")


def _scripted_progress_pool(schema: str, *, progress_seq: int) -> _StubPool:
    """A pool answering one schema's progress read plus the render tier's pages.

    The progress statement is scripted with its schema qualifier, so a router
    serving another app's schema fails loudly instead of quietly answering this
    row. The fleet console's own reads are the shared render-tier scripts, so
    each app's ``GET /`` renders its empty fleet without inventing rows.
    """
    return _StubPool(
        scripts={
            **RENDER_ONLY_SCRIPTS,
            f'"{schema}".jobs WHERE id = $1': StubRecord(
                {
                    "status": "running",
                    "progress_seq": progress_seq,
                    "progress_state": {"step": progress_seq},
                }
            ),
        }
    )


async def test_the_nested_progress_routes_enforce_the_injected_sse_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The cap the admin's nested progress routes enforce is the injected
    instance's, not the ambient environment's: the ambient limit disagrees, and
    one held stream is enough to refuse the next."""
    monkeypatch.setenv("TASKQ_PROGRESS_MAX_SSE_CONNECTIONS", "9")
    redis = _ProgressRedis()
    bundle = create_router(
        _scripted_progress_pool("nested_cap", progress_seq=3),  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
        redis_client=redis,  # pyright: ignore[reportArgumentType]  # Why: duck-typed Redis double.
        settings=_loaded_settings(
            TASKQ_SCHEMA_NAME="nested_cap", TASKQ_PROGRESS_MAX_SSE_CONNECTIONS="1"
        ),
    )
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    stream_url = f"/admin/jobs/api/job/{_PROGRESS_JOB_ID}/progress/stream"

    release = asyncio.Event()
    held = asyncio.create_task(open_sse_stream(app, stream_url, hold_until=release))
    try:
        await asyncio.wait_for(redis.pubsub_instance.subscribed.wait(), timeout=5.0)
        rejected = await open_sse_stream(app, stream_url)
    finally:
        release.set()
        held_status = await held

    assert held_status == 200
    assert rejected == 429


def test_shared_admin_router_keeps_nested_progress_degraded_latch_per_app(
    structlog_capture: list[dict[str, Any]],
) -> None:
    """One shared router keeps each app's degraded-mode log latch independent."""
    bundle = create_router(StubPool(), base_path="/admin")  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    apps = []
    for _ in range(2):
        app = FastAPI()
        setup_admin_state(app, bundle)
        app.include_router(bundle.router, prefix="/admin")
        apps.append(app)
    url = f"/admin/jobs/api/job/{_PROGRESS_JOB_ID}/progress/stream"

    for app in apps:
        client = TestClient(app)
        for _ in range(2):
            assert client.get(url).status_code == 503

    events = [
        event
        for event in structlog_capture
        if event.get("event") == "progress-stream-polling-degraded"
    ]
    assert len(events) == 2
    runtimes = [app.state.taskq_runtime_state for app in apps]
    assert runtimes[0] is not runtimes[1]
    assert all(runtime.progress_degraded_mode_logged for runtime in runtimes)


async def test_shared_admin_router_keeps_resolver_warning_latches_per_app(
    structlog_capture: list[dict[str, Any]],
) -> None:
    """One shared router warns once per app for an ambiguous live resolver."""
    bundle = create_router(base_path="/admin", settings=_loaded_settings())
    apps: list[FastAPI] = []
    for _ in range(2):
        redis = _ProgressRedis()
        app = FastAPI()
        setup_admin_state(
            app,
            bundle,
            pg_pool=_scripted_progress_pool("taskq", progress_seq=5),  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
            redis_client=redis,  # pyright: ignore[reportArgumentType]  # Why: duck-typed Redis double.
        )
        app.include_router(bundle.router, prefix="/admin")

        def make_resolver(redis_client: Any) -> Callable[..., Any]:
            def resolve_with_default(_unused: str = "") -> Any:
                return redis_client

            return resolve_with_default

        app.dependency_overrides[get_redis_client] = make_resolver(redis)
        apps.append(app)

    url = f"/admin/jobs/api/job/{_PROGRESS_JOB_ID}/progress/stream"
    for app in apps:
        for _ in range(2):
            assert await open_sse_stream(app, url) == 200

    events = [
        event
        for event in structlog_capture
        if event.get("event") == "progress-stream-resolver-not-reinvocable"
    ]
    assert [event["resolver_kind"] for event in events] == ["redis_client", "redis_client"]
    assert all(
        app.state.taskq_runtime_state.progress_not_reinvocable_logged == {"redis_client"}
        for app in apps
    )


async def test_shared_admin_router_resolves_nested_progress_timeout_and_cap_per_app() -> None:
    """Timeout and stream cap come from each app's live state, not the bundle."""
    bundle = create_router(base_path="/admin", settings=_loaded_settings())
    pool_a = _TimeoutRecordingPool(progress_seq=1)
    pool_b = _TimeoutRecordingPool(progress_seq=2)
    redis_a = _ProgressRedis()
    redis_b = _ProgressRedis()
    app_a = FastAPI()
    app_b = FastAPI()
    setup_admin_state(
        app_a,
        bundle,
        pg_pool=pool_a,  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
        redis_client=redis_a,  # pyright: ignore[reportArgumentType]  # Why: duck-typed Redis double.
    )
    setup_admin_state(
        app_b,
        bundle,
        pg_pool=pool_b,  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
        redis_client=redis_b,  # pyright: ignore[reportArgumentType]  # Why: duck-typed Redis double.
    )
    app_a.include_router(bundle.router, prefix="/admin")
    app_b.include_router(bundle.router, prefix="/admin")
    app_a.state.taskq_settings = _loaded_settings(
        TASKQ_SCHEMA_NAME="taskq",
        TASKQ_ADMIN_ACQUIRE_TIMEOUT="0.5",
        TASKQ_PROGRESS_MAX_SSE_CONNECTIONS="1",
    )
    app_b.state.taskq_settings = _loaded_settings(
        TASKQ_SCHEMA_NAME="taskq",
        TASKQ_ADMIN_ACQUIRE_TIMEOUT="2.5",
        TASKQ_PROGRESS_MAX_SSE_CONNECTIONS="2",
    )
    state_url = f"/admin/jobs/api/job/{_PROGRESS_JOB_ID}/state"
    stream_url = f"/admin/jobs/api/job/{_PROGRESS_JOB_ID}/progress/stream"

    async with (
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app_a), base_url="http://alpha"
        ) as client_a,
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app_b), base_url="http://beta"
        ) as client_b,
    ):
        state_a = await client_a.get(state_url)
        state_b = await client_b.get(state_url)
        assert state_a.status_code == 200, state_a.text
        assert state_b.status_code == 200, state_b.text
        assert pool_a.acquire_timeouts
        assert set(pool_a.acquire_timeouts) == {0.5}
        assert pool_b.acquire_timeouts
        assert set(pool_b.acquire_timeouts) == {2.5}

        release_a = asyncio.Event()
        release_b = asyncio.Event()
        opened_a = asyncio.Event()
        opened_b = [asyncio.Event(), asyncio.Event()]
        held_a = asyncio.create_task(
            open_sse_stream(app_a, stream_url, hold_until=release_a, opened=opened_a)
        )
        held_b = [
            asyncio.create_task(
                open_sse_stream(app_b, stream_url, hold_until=release_b, opened=opened)
            )
            for opened in opened_b
        ]
        try:
            await asyncio.wait_for(opened_a.wait(), timeout=5.0)
            for opened in opened_b:
                await asyncio.wait_for(opened.wait(), timeout=5.0)
            rejected_a = await open_sse_stream(app_a, stream_url)
            rejected_b = await open_sse_stream(app_b, stream_url)
        finally:
            release_a.set()
            release_b.set()
            held_statuses = await asyncio.gather(held_a, *held_b)

    assert held_statuses == [200, 200, 200]
    assert rejected_a == 429
    assert rejected_b == 429


async def test_replacing_bundle_changes_progress_cap_without_disrupting_active_stream() -> None:
    """A new cap installs a fresh semaphore while in-flight leases keep the old."""
    redis_one = _ProgressRedis()
    bundle_one = create_router(
        _scripted_progress_pool("taskq", progress_seq=1),  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
        redis_client=redis_one,  # pyright: ignore[reportArgumentType]  # Why: duck-typed Redis double.
        base_path="/admin",
        settings=_loaded_settings(
            TASKQ_SCHEMA_NAME="taskq", TASKQ_PROGRESS_MAX_SSE_CONNECTIONS="1"
        ),
    )
    app = FastAPI()
    setup_admin_state(app, bundle_one)
    app.include_router(bundle_one.router, prefix="/admin")
    runtime = app.state.taskq_runtime_state
    stream_url = f"/admin/jobs/api/job/{_PROGRESS_JOB_ID}/progress/stream"
    release = asyncio.Event()
    held = asyncio.create_task(open_sse_stream(app, stream_url, hold_until=release))
    try:
        await asyncio.wait_for(redis_one.pubsub_instance.subscribed.wait(), timeout=5.0)
        budget = runtime.progress_sse_budget
        assert budget is not None and budget[0] == 1
        old_semaphore = budget[1]
        assert old_semaphore.locked()

        redis_two = _ProgressRedis()
        replacement = create_router(
            _scripted_progress_pool("taskq", progress_seq=2),  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
            redis_client=redis_two,  # pyright: ignore[reportArgumentType]  # Why: duck-typed Redis double.
            base_path="/admin",
            settings=_loaded_settings(
                TASKQ_SCHEMA_NAME="taskq", TASKQ_PROGRESS_MAX_SSE_CONNECTIONS="2"
            ),
        )
        setup_admin_state(app, replacement)

        new_status = await open_sse_stream(app, stream_url)
        new_budget = runtime.progress_sse_budget
        assert new_status == 200
        assert new_budget is not None and new_budget[0] == 2
        assert new_budget[1] is not old_semaphore
        assert old_semaphore.locked()
    finally:
        release.set()
        held_status = await held

    assert held_status == 200
    assert not old_semaphore.locked()


async def test_shared_admin_router_resolves_nested_session_verifier_per_app() -> None:
    """Each app's published session verifier gates its own nested stream."""
    bundle = create_router(base_path="/admin", settings=_loaded_settings())
    app_a = FastAPI()
    app_b = FastAPI()
    for app in (app_a, app_b):
        setup_admin_state(
            app,
            bundle,
            pg_pool=_scripted_progress_pool("taskq", progress_seq=5),  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
            redis_client=_ProgressRedis(),  # pyright: ignore[reportArgumentType]  # Why: duck-typed Redis double.
        )
        app.include_router(bundle.router, prefix="/admin")

    async def _deny(_request: Request) -> bool:
        return False

    async def _allow(_request: Request) -> bool:
        return True

    app_a.state.taskq_session_verifier = _deny
    app_b.state.taskq_session_verifier = _allow
    url = f"/admin/jobs/api/job/{_PROGRESS_JOB_ID}/progress/stream"
    frames_a: list[str] = []
    frames_b: list[str] = []

    status_a = await open_sse_stream(app_a, url, frames=frames_a)
    status_b = await open_sse_stream(app_b, url, frames=frames_b)

    assert (status_a, status_b) == (200, 200)
    assert "data:" not in "".join(frames_a)
    assert "data:" in "".join(frames_b)


async def test_legacy_manual_wiring_keeps_captured_verifier_for_nested_progress() -> None:
    """Non-namespaced manual wiring still falls back to the captured verifier."""

    async def _deny(_request: Request) -> bool:
        return False

    app, _bundle = legacy_wired_admin_app(
        _scripted_progress_pool("taskq", progress_seq=5),  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
        schema="taskq",
        base_path="/legacy",
        redis_client=_ProgressRedis(),  # pyright: ignore[reportArgumentType]  # Why: duck-typed Redis double.
        session_verifier=_deny,
    )
    frames: list[str] = []

    status = await open_sse_stream(
        app,
        f"/legacy/jobs/api/job/{_PROGRESS_JOB_ID}/progress/stream",
        frames=frames,
    )

    assert status == 200
    assert "data:" not in "".join(frames)


def test_an_unloaded_settings_instance_is_refused(stub_pool: _StubPool) -> None:
    """A bare instance carries field defaults but no validated topology, so
    serving from it would answer the schema and auth gate from values nobody
    chose."""
    with pytest.raises(ValueError, match="never ran a load"):
        create_router(stub_pool, settings=TaskQSettings())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.


@pytest.mark.parametrize(
    "settings",
    [42, object(), ["admin_ui_polling_interval_seconds"], "taskq"],
    ids=["int", "object", "list", "str"],
)
def test_a_settings_type_that_is_neither_settings_nor_mapping_is_refused(
    stub_pool: _StubPool, settings: object
) -> None:
    with pytest.raises(TypeError, match="loaded TaskQSettings"):
        create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
            stub_pool,
            settings=settings,  # type: ignore[arg-type]  # Why: the runtime type guard is what this pins; the annotation forbids the value on purpose.
        )


def test_a_mapping_supplies_settings_field_values(
    stub_pool: _StubPool,
) -> None:
    """The mapping form is a set of field overrides resolved by the settings
    loader, so its values reach the same places a loaded instance's do."""
    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        stub_pool, settings={"admin_ui_polling_interval_seconds": "3.5"}
    )

    assert bundle.templates.globals["poll_interval_ms"] == 3500


def test_a_mapping_with_an_unknown_field_is_refused(stub_pool: _StubPool) -> None:
    """A misspelt key must not be silently dropped: the operator would then
    believe a setting took effect that never did."""
    with pytest.raises(ValueError, match="admin_ui_polling_intervall"):
        create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
            stub_pool, settings={"admin_ui_polling_intervall": "3.5"}
        )


def test_settings_none_keeps_the_environment_cascade(
    stub_pool: _StubPool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The default form resolves the ``.env`` cascade and process environment,
    including the schema and polling interval."""
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "ambient_schema")
    monkeypatch.setenv("TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS", "4.5")

    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.

    assert bundle.schema == "ambient_schema"
    assert bundle.templates.globals["poll_interval_ms"] == 4500


# ── Schema precedence ─────────────────────────────────────────────────
#
# ``explicit schema=`` > the ``client``'s schema > ``resolved_settings``'
# ``schema_name`` > the model default (``"taskq"``). The resolved schema is
# the bundle's, published as ``app.state.taskq_schema``, and the nested
# progress routes read it per request through the admin's resolver.


def test_an_explicit_schema_wins_over_the_injected_settings_schema(
    stub_pool: _StubPool,
) -> None:
    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        stub_pool,
        schema="explicit_schema",
        settings=_loaded_settings(TASKQ_SCHEMA_NAME="settings_schema"),
    )

    assert bundle.schema == "explicit_schema"


def test_an_explicit_schema_replaces_an_invalid_mapping_schema_before_validation(
    stub_pool: _StubPool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The unused mapping and ambient schema cannot reject the explicit winner."""
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "also-invalid")

    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        stub_pool,
        schema="explicit_schema",
        settings={"schema_name": "invalid-schema"},
    )

    assert bundle.schema == "explicit_schema"


def test_the_clients_schema_replaces_an_invalid_mapping_schema_before_validation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A wired client owns the schema without validating the unused mapping value."""
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "also-invalid")

    bundle = create_router(
        client=_unopened_client(schema="client_schema"),
        settings={"schema_name": "invalid-schema"},
    )

    assert bundle.schema == "client_schema"


def test_an_injected_settings_schema_wins_over_the_ambient_one(
    stub_pool: _StubPool, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "ambient_schema")

    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        stub_pool, settings=_loaded_settings(TASKQ_SCHEMA_NAME="settings_schema")
    )

    assert bundle.schema == "settings_schema"


def test_a_settings_schema_left_unset_falls_back_to_the_model_default(
    stub_pool: _StubPool, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("TASKQ_SCHEMA_NAME", raising=False)

    bundle = create_router(stub_pool, settings=_loaded_settings())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.

    assert bundle.schema == "taskq"


def test_the_clients_schema_outranks_the_injected_settings_schema() -> None:
    """A client's schema is the one its pool, backend, and enqueues use, so
    inheriting it keeps the admin's reads and writes together."""
    tq = _unopened_client(schema="client_schema")

    bundle = create_router(
        client=tq, settings=_loaded_settings(TASKQ_SCHEMA_NAME="settings_schema")
    )

    assert bundle.schema == "client_schema"
    assert bundle.settings.schema_name == "settings_schema", (
        "the client's schema decides the mount; the injected instance is still "
        "what the bundle serves every other setting from"
    )


def test_a_backend_on_another_schema_is_refused_against_the_resolved_schema(
    stub_pool: _StubPool,
) -> None:
    """Resolution happens before the backend check, so a backend disagreeing
    with the settings-derived schema is refused at construction rather than
    reading one schema while writing another."""
    backend = postgres_backend_for_pool(stub_pool, "other_schema")

    with pytest.raises(ValueError, match="does not match the admin schema"):
        create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
            stub_pool,
            backend=backend,
            settings=_loaded_settings(TASKQ_SCHEMA_NAME="settings_schema"),
        )


# ── Two assembled admin + progress apps in one process ────────────────


async def test_two_assembled_admin_apps_keep_their_injected_settings_isolated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two apps assembled through the production entry points - ``TaskQ``, the
    admin factory, ``setup_admin_state``, and the nested progress routes -
    serve their own settings, schema, polling interval, cookie/framing policy,
    and progress state and stream in one process.

    Every ambient value disagrees with both apps, and the ambient acquire bound
    is not a number: an assembly that fell back to the environment cascade
    would fail before serving rather than quietly agreeing with the ambient
    environment.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "ambient_schema")
    monkeypatch.setenv("TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS", "42")
    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "true")
    monkeypatch.setenv("TASKQ_ADMIN_UI_FRAME_ANCESTORS", "self")
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "not-a-number")

    assembled: dict[str, tuple[FastAPI, TaskQSettings, _ProgressRedis]] = {}
    clients: list[TaskQ] = []
    try:
        for name, polling, secure_cookies, frame_ancestors, progress_seq in (
            ("alpha", "7.5", "true", "self", 11),
            ("beta", "1.5", "false", "none", 22),
        ):
            schema = f"{name}_schema"
            settings = _loaded_settings(
                TASKQ_SCHEMA_NAME=schema,
                TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS=polling,
                TASKQ_ADMIN_UI_SECURE_COOKIES=secure_cookies,
                TASKQ_ADMIN_UI_FRAME_ANCESTORS=frame_ancestors,
            )
            redis = _ProgressRedis()
            client = TaskQ(
                pool=_scripted_progress_pool(schema, progress_seq=progress_seq),  # type: ignore[arg-type]  # Why: duck-typed pool double; any object stands in for a caller-owned pool.
                settings=settings,
                redis_client=redis,
            )
            await client.open()
            clients.append(client)
            bundle = create_router(client=client, settings=settings)
            app = FastAPI()
            setup_admin_state(app, bundle)
            app.include_router(bundle.router, prefix="/admin")
            assembled[name] = (app, settings, redis)

        alpha_app, alpha_settings, alpha_redis = assembled["alpha"]
        beta_app, beta_settings, beta_redis = assembled["beta"]

        async with (
            settled_sse_shutdown_watcher(),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=alpha_app),
                base_url="http://alpha",
                follow_redirects=False,
            ) as alpha_client,
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=beta_app),
                base_url="http://beta",
                follow_redirects=False,
            ) as beta_client,
        ):
            alpha_root = await alpha_client.get("/admin/")
            beta_root = await beta_client.get("/admin/")
            alpha_mode = await alpha_client.get("/admin/sse/mode")
            beta_mode = await beta_client.get("/admin/sse/mode")
            alpha_state = await alpha_client.get(f"/admin/jobs/api/job/{_PROGRESS_JOB_ID}/state")
            beta_state = await beta_client.get(f"/admin/jobs/api/job/{_PROGRESS_JOB_ID}/state")
            alpha_frames: list[str] = []
            beta_frames: list[str] = []
            alpha_stream = await open_sse_stream(
                alpha_app,
                f"/admin/jobs/api/job/{_PROGRESS_JOB_ID}/progress/stream",
                frames=alpha_frames,
            )
            beta_stream = await open_sse_stream(
                beta_app,
                f"/admin/jobs/api/job/{_PROGRESS_JOB_ID}/progress/stream",
                frames=beta_frames,
            )

        # Published state: each app serves its own instance, schema, and
        # polling interval, and nothing loaded from the environment.
        assert alpha_app.state.taskq_settings is alpha_settings
        assert beta_app.state.taskq_settings is beta_settings
        assert alpha_app.state.taskq_settings is not beta_app.state.taskq_settings
        assert (alpha_app.state.taskq_schema, beta_app.state.taskq_schema) == (
            "alpha_schema",
            "beta_schema",
        )
        assert alpha_app.state.taskq_templates.globals["poll_interval_ms"] == 7500
        assert beta_app.state.taskq_templates.globals["poll_interval_ms"] == 1500

        # Security headers follow each app's own cookie and framing policy.
        assert alpha_root.status_code == 200
        assert beta_root.status_code == 200
        assert "Fleet overview" in alpha_root.text
        assert "Fleet overview" in beta_root.text
        assert alpha_root.headers["content-security-policy"] == "frame-ancestors 'self'"
        assert beta_root.headers["content-security-policy"] == "frame-ancestors 'none'"
        assert alpha_root.headers["x-frame-options"] == "SAMEORIGIN"
        assert beta_root.headers["x-frame-options"] == "DENY"
        # Every HTML page mints the synchronizer token, under this app's own
        # cookie policy: alpha marks it Secure, beta does not.
        assert "Secure" in alpha_root.headers["set-cookie"]
        assert "Secure" not in beta_root.headers["set-cookie"]
        # The cookie is minted on a 200 response; the mode probe is the one
        # such route here that reads neither Postgres nor the render scripts.
        assert (alpha_mode.status_code, beta_mode.status_code) == (200, 200)
        alpha_cookie = alpha_mode.headers["set-cookie"]
        beta_cookie = beta_mode.headers["set-cookie"]
        assert "Secure" in alpha_cookie and "Secure" not in beta_cookie

        # Progress state and stream answer each app's own schema: the reads
        # are scripted per schema, and each stream subscribed its own channel.
        assert alpha_state.status_code == 200, alpha_state.text
        assert beta_state.status_code == 200, beta_state.text
        assert alpha_state.json()["progress_seq"] == 11
        assert beta_state.json()["progress_seq"] == 22
        assert alpha_stream == 200
        assert beta_stream == 200
        assert '{"step":11}' in "".join(alpha_frames)
        assert '{"step":22}' in "".join(beta_frames)
        assert alpha_redis.pubsub_instance.subscribed_channels == [
            progress_channel("alpha_schema", _PROGRESS_JOB_ID)
        ]
        assert beta_redis.pubsub_instance.subscribed_channels == [
            progress_channel("beta_schema", _PROGRESS_JOB_ID)
        ]

        # Nothing mutated the process environment to get there.
        assert os.environ["TASKQ_SCHEMA_NAME"] == "ambient_schema"
        assert os.environ["TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS"] == "42"
    finally:
        for client in clients:
            await client.close()


# ── Host post-auth dependencies (``dependencies=``) ─────────────────────
#
# ``create_router(dependencies=...)`` splices the host's own dependencies
# between authentication and the admin cache dependencies on every dynamic
# route. The execution order is the contract: a guard may read the principal
# authentication resolved, and must refuse before the cache dependency's
# clock probe makes any pool checkout.


def _ordered_dependency_client(
    pool: Any,
    order: list[str],
    host_observation: dict[str, Any],
) -> TestClient:
    """A TestClient whose router runs one recording host post-auth dependency.

    *order* collects ``"auth"`` then ``"host"`` as the request passes through
    them; *host_observation* captures what the host dependency saw on
    ``request.state`` while it ran. The schema is pinned so the render and
    progress scripts (keyed to ``"taskq"``) answer regardless of the ambient
    environment.
    """
    from fastapi import Depends

    def allow_auth() -> str:
        order.append("auth")
        return "ops-admin"

    async def host_guard(request: Request) -> None:
        order.append("host")
        host_observation["auth_passed"] = getattr(request.state, "_taskq_auth_passed", None)
        host_observation["principal"] = getattr(request.state, "principal", None)
        host_observation["caches_published"] = hasattr(request.state, "taskq_db_clock_offset")

    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        pool,
        auth_dependency=allow_auth,
        dependencies=[Depends(host_guard)],
        schema="taskq",
    )
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    return TestClient(app)


def test_host_post_auth_dependencies_run_after_auth_and_before_the_caches(
    stub_pool: _StubPool,
) -> None:
    """On a dynamic HTML route the host dependency runs after authentication
    published the principal and before the cache dependency published the
    request's caches."""
    order: list[str] = []
    observation: dict[str, Any] = {}
    client = _ordered_dependency_client(stub_pool, order, observation)

    assert client.get("/queues").status_code == 200

    assert order == ["auth", "host"]
    assert observation == {
        "auth_passed": True,
        "principal": "ops-admin",
        "caches_published": False,
    }


def test_host_dependencies_run_in_order_before_caches_reach_the_handler(
    stub_pool: _StubPool,
) -> None:
    """Multiple host guards retain their declared order, and the handler runs
    with the caches that the router publishes only after those guards pass."""
    from fastapi import Depends

    order: list[str] = []

    def allow_auth() -> None:
        order.append("auth")

    def tenant_guard() -> None:
        order.append("tenant")

    def role_guard() -> None:
        order.append("role")

    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        stub_pool,
        auth_dependency=allow_auth,
        dependencies=[Depends(tenant_guard), Depends(role_guard)],
        schema="taskq",
    )

    @bundle.router.get("/ordered-host-guards")
    def ordered_handler(request: Request) -> dict[str, bool]:
        order.append("handler")
        return {"cache_published": hasattr(request.state, "taskq_db_clock_offset")}

    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)

    response = TestClient(app).get("/ordered-host-guards")

    assert response.status_code == 200
    assert response.json() == {"cache_published": True}
    assert order == ["auth", "tenant", "role", "handler"]


def test_host_post_auth_dependencies_cover_json_and_nested_progress_routes() -> None:
    """The JSON and nested progress routes run the same post-auth chain, and
    the shared auth dependency runs exactly once per request there: the
    nested progress router's own auth gate reuses FastAPI's per-request
    dependency cache."""
    order: list[str] = []
    observation: dict[str, Any] = {}
    # The render tier's page scripts plus the nested progress read, so one
    # pool serves the JSON count route and the nested state route.
    pool = StubPool(
        scripts={
            **RENDER_ONLY_SCRIPTS,
            'SELECT progress_state, progress_seq, status FROM "taskq".jobs WHERE id = $1': StubRecord(
                {"status": "running", "progress_seq": 1, "progress_state": {"step": 1}}
            ),
        }
    )
    client = _ordered_dependency_client(pool, order, observation)

    jobs_count = client.get("/jobs/count")
    assert jobs_count.status_code == 200, jobs_count.text
    assert order == ["auth", "host"]
    assert observation["auth_passed"] is True
    assert observation["caches_published"] is False

    order.clear()
    state = client.get(f"/jobs/api/job/{_PROGRESS_JOB_ID}/state")
    assert state.status_code == 200, state.text
    assert state.json()["progress_seq"] == 1
    assert order == ["auth", "host"], (
        "auth runs once for the whole nested-route request, not again through "
        "the progress router's own gate"
    )
    assert observation == {
        "auth_passed": True,
        "principal": "ops-admin",
        "caches_published": False,
    }


def test_host_dependencies_never_run_when_authentication_refuses(
    make_app: Callable[..., Any],
) -> None:
    """An authentication refusal short-circuits both the host guards and the
    admin cache dependency, leaving the caller on the pre-auth error page."""
    from fastapi import Depends, HTTPException

    pool = CheckoutRecordingPool()
    host_calls: list[str] = []

    def deny_auth() -> None:
        raise HTTPException(status_code=401, detail="sign in first")

    def host_guard() -> None:
        host_calls.append("host")

    client = make_app(
        pool=pool,
        auth_dependency=deny_auth,
        dependencies=[Depends(host_guard)],
    )

    response = client.get("/queues", headers={"Accept": "text/html"})

    assert response.status_code == 401
    assert "<nav" not in response.text
    assert host_calls == []
    assert pool.checkouts == 0


def test_the_dependencies_snapshot_is_taken_at_construction(
    stub_pool: _StubPool,
) -> None:
    """Mutating the sequence the host passed after ``create_router`` returns
    cannot change routing: the router serves the dependencies it was built
    with, not the list's later contents."""
    from fastapi import Depends

    order: list[str] = []

    def allow_auth() -> None:
        return None

    async def guard(request: Request) -> None:
        order.append("host")

    async def late_bomb(request: Request) -> None:
        raise AssertionError("a dependency appended after construction must never run")

    dependencies: list[Any] = [Depends(guard)]
    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        stub_pool, auth_dependency=allow_auth, dependencies=dependencies, schema="taskq"
    )
    dependencies.append(Depends(late_bomb))

    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)

    assert TestClient(app).get("/queues").status_code == 200
    assert order == ["host"]


@pytest.mark.parametrize(
    "bad_dependencies",
    [
        pytest.param(lambda: None, id="bare-callable"),
        pytest.param("taskq.web.admin", id="string"),
        pytest.param(object(), id="non-sequence-object"),
        pytest.param([lambda: None], id="list-of-callable"),
        pytest.param([object()], id="list-of-object"),
    ],
)
def test_dependencies_entries_that_are_not_depends_are_refused_at_construction(
    stub_pool: _StubPool, bad_dependencies: Any
) -> None:
    """A non-``Depends`` entry (or a non-sequence ``dependencies`` value) is
    the host's configuration bug and fails at ``create_router`` rather than
    surfacing as a routing error on the first request."""
    with pytest.raises(TypeError, match="Depends"):
        create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
            stub_pool,
            dependencies=bad_dependencies,  # type: ignore[arg-type]  # Why: the runtime type guard is what this pins; the annotation forbids the value on purpose.
        )


def test_security_entries_are_accepted_like_depends(stub_pool: _StubPool) -> None:
    """``fastapi.Security(...)`` builds a ``params.Depends`` subclass, so the
    same parameter carries host guards written either way - and the guard
    actually runs on the dynamic routes."""
    from fastapi import Security

    order: list[str] = []

    def allow_auth() -> None:
        return None

    async def guard(request: Request) -> None:
        order.append("host")

    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        stub_pool, auth_dependency=allow_auth, dependencies=[Security(guard)], schema="taskq"
    )

    @bundle.router.get("/security-guard")
    def protected_route() -> dict[str, bool]:
        return {"served": True}

    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)

    response = TestClient(app).get("/security-guard")
    assert response.status_code == 200
    assert order == ["host"]


def test_static_assets_run_no_host_dependency_even_when_one_always_refuses(
    make_app: Callable[..., Any],
) -> None:
    """A host post-auth dependency that refuses everything still leaves the
    static assets serving: an unauthenticated error page has to be able to
    load its stylesheet. The same guard is provably live on the dynamic
    routes in the same app."""
    from fastapi import Depends, HTTPException

    events: list[str] = []

    def allow_auth() -> None:
        events.append("auth")

    async def refuse(request: Request) -> None:
        auth_passed = getattr(request.state, "_taskq_auth_passed", False)
        events.append(f"host:{auth_passed}")
        raise HTTPException(status_code=503, detail="host guard refuses everything")

    pool = CheckoutRecordingPool()
    client = make_app(pool=pool, auth_dependency=allow_auth, dependencies=[Depends(refuse)])

    for asset_path in ("/static/admin.css", "/static/chrome.js"):
        assert client.get(asset_path).status_code == 200, asset_path
    assert events == [], "a static asset runs neither authentication nor host dependencies"

    for dynamic_path in ("/queues", "/sse/jobs"):
        assert client.get(dynamic_path).status_code == 503, dynamic_path
    assert events == ["auth", "host:True", "auth", "host:True"]
    assert pool.checkouts == 0, "a refused guard runs before the admin cache checkout"


@pytest.mark.parametrize("status_code", [403, 503])
def test_a_post_auth_dependency_refusal_renders_authenticated_chrome(
    make_app: Callable[..., Any], status_code: int
) -> None:
    """A post-auth dependency's refusal is answered with the full navigation
    chrome, because authentication already set ``_taskq_auth_passed`` when the
    guard raised - the caller got through auth and is refused for another
    reason, unlike a pre-auth refusal's minimal chrome."""
    from fastapi import Depends, HTTPException

    def allow_auth() -> None:
        return None

    async def refuse_after_auth(request: Request) -> None:
        raise HTTPException(status_code=status_code, detail="post-auth refusal")

    client = make_app(
        auth_dependency=allow_auth,
        dependencies=[Depends(refuse_after_auth)],
    )

    response = client.get("/queues", headers={"Accept": "text/html"})

    assert response.status_code == status_code
    assert response.headers["content-type"].startswith("text/html")
    assert "<nav" in response.text, "authenticated chrome carries the navigation"
    assert 'href="/queues"' in response.text


# ── Host extra form fields (``extra_form_fields=``) ─────────────────────


def test_admin_router_defaults_to_no_extra_form_fields() -> None:
    """Direct router construction keeps its previous calling convention."""
    router = _factory_mod.AdminRouter(
        workflows_enabled=True,
        index_route_name="taskq_admin_index",
    )

    assert router.extra_form_fields == frozenset()


@pytest.mark.parametrize(
    ("supplied", "expected"),
    [
        pytest.param(None, frozenset(), id="none"),
        pytest.param([], frozenset(), id="empty-list"),
        pytest.param((), frozenset(), id="empty-tuple"),
        pytest.param(set(), frozenset(), id="empty-set"),
        pytest.param(["host_csrf_token"], frozenset({"host_csrf_token"}), id="list"),
        pytest.param(("host_csrf_token",), frozenset({"host_csrf_token"}), id="tuple"),
        pytest.param({"host_csrf_token"}, frozenset({"host_csrf_token"}), id="set"),
        pytest.param(
            frozenset({"host_csrf_token"}), frozenset({"host_csrf_token"}), id="frozenset"
        ),
        pytest.param(
            (name for name in ("host_csrf_token", "host_csrf_token")),
            frozenset({"host_csrf_token"}),
            id="generator-deduplicated",
        ),
        pytest.param(
            iter(["X-CSRF-Token", "host.csrf", "_csrf", "host.令牌"]),
            frozenset({"X-CSRF-Token", "host.csrf", "_csrf", "host.令牌"}),
            id="one-shot-iterator",
        ),
    ],
)
def test_extra_form_fields_arrive_as_one_frozen_deduplicated_set(
    stub_pool: _StubPool, supplied: Any, expected: frozenset[str]
) -> None:
    """Whatever iterable the host builds the names from - a generator included,
    since it is consumed here and never again - arrives as the one immutable set
    the route modules read when they fix their allowlists."""
    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        stub_pool, extra_form_fields=supplied
    )

    assert isinstance(bundle.router.extra_form_fields, frozenset)
    assert bundle.router.extra_form_fields == expected


@pytest.mark.parametrize(
    ("supplied", "expected_error", "expected_match"),
    [
        pytest.param(
            "host_csrf_token", TypeError, r"extra_form_fields.*bare str", id="bare-string"
        ),
        pytest.param(
            b"host_csrf_token", TypeError, r"extra_form_fields.*bare bytes", id="bare-bytes"
        ),
        pytest.param(7, TypeError, r"extra_form_fields.*iterable", id="non-iterable"),
        pytest.param([123], TypeError, r"extra_form_fields.*string", id="non-string-entry"),
        pytest.param(
            ["host_csrf_token", None], TypeError, r"extra_form_fields.*string", id="none-entry"
        ),
        pytest.param([""], ValueError, "extra_form_fields", id="empty-name"),
        pytest.param(["host csrf"], ValueError, "extra_form_fields", id="space-in-name"),
        pytest.param(
            [" host_csrf_token "], ValueError, "extra_form_fields", id="surrounding-whitespace"
        ),
        pytest.param(["host\tcsrf"], ValueError, "extra_form_fields", id="tab"),
        pytest.param(["host\ncsrf"], ValueError, "extra_form_fields", id="newline"),
        pytest.param(["host\x00csrf"], ValueError, "extra_form_fields", id="nul"),
        pytest.param(["host\x7fcsrf"], ValueError, "extra_form_fields", id="delete-control"),
        pytest.param(["host\x85csrf"], ValueError, "extra_form_fields", id="c1-control"),
    ],
)
def test_extra_form_fields_rejects_invalid_iterables_and_names(
    stub_pool: _StubPool,
    supplied: Any,
    expected_error: type[Exception],
    expected_match: str,
) -> None:
    """Bare strings, non-iterables, non-string entries, and names outside the
    field-name contract fail here, before a router exists."""
    with pytest.raises(expected_error, match=expected_match):
        create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
            stub_pool,
            extra_form_fields=supplied,  # type: ignore[arg-type]  # Why: the runtime guard is what this pins; the annotation forbids the value on purpose.
        )


def test_an_iterable_failure_keeps_its_own_error(stub_pool: _StubPool) -> None:
    """A failure inside the host's iterator is not a non-iterable declaration."""

    def broken_names() -> Iterator[str]:
        yield "host_csrf_token"
        raise TypeError("host generator failed")

    with pytest.raises(TypeError, match="host generator failed"):
        create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
            stub_pool,
            extra_form_fields=broken_names(),
        )


# ── Workflow surface opt-out ────────────────────────────────────────────


def test_the_workflow_surface_is_served_by_default(stub_pool: _StubPool) -> None:
    """The default settings keep the whole workflow surface: the bundle reports
    the switch on, and the templates render against the same answer."""
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.

    assert bundle.workflows_enabled is True
    assert bundle.templates.globals["workflows_enabled"] is True


@pytest.mark.parametrize(
    ("settings_env", "enable_workflows", "expected"),
    [
        pytest.param({}, None, True, id="settings-default"),
        pytest.param({"TASKQ_ADMIN_UI_WORKFLOWS_ENABLED": "false"}, None, False, id="settings-off"),
        pytest.param(
            {"TASKQ_ADMIN_UI_WORKFLOWS_ENABLED": "false"},
            True,
            True,
            id="explicit-on-overrides-settings-off",
        ),
        pytest.param({}, False, False, id="explicit-off-overrides-settings-default"),
    ],
)
def test_enable_workflows_resolves_over_the_settings(
    stub_pool: _StubPool,
    settings_env: dict[str, str],
    enable_workflows: bool | None,
    expected: bool,
) -> None:
    """``enable_workflows`` wins over ``admin_ui_workflows_enabled`` in both
    directions, and the one resolved answer reaches the templates."""
    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        stub_pool,
        settings=_loaded_settings(**settings_env),
        enable_workflows=enable_workflows,
    )

    assert bundle.workflows_enabled is expected
    assert bundle.templates.globals["workflows_enabled"] is expected
    route_paths = {getattr(route, "path", None) for route in bundle.router.routes}  # pyright: ignore[reportUnknownVariableType]  # Why: APIRouter.routes is not fully typed.
    for path in (
        "/workflows",
        "/api/runs/{run_id}/stream",
        "/api/flow/{flow_id}/progress/stream",
    ):
        assert (path in route_paths) is expected


def test_the_ambient_environment_can_disable_the_workflow_surface(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """``taskq ui serve`` (which passes its loaded settings) and an embedded
    host that passes none both resolve the switch from the environment."""
    monkeypatch.setenv("TASKQ_ADMIN_UI_WORKFLOWS_ENABLED", "false")

    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.

    assert bundle.workflows_enabled is False
    assert bundle.templates.globals["workflows_enabled"] is False


def test_a_workflow_app_is_accepted_while_the_surface_is_enabled(stub_pool: _StubPool) -> None:
    """The contradiction guard is not over-broad: the shipped default pairs a
    workflow app with its surface."""
    workflow_app = object()

    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        stub_pool, workflow_app=workflow_app
    )

    assert bundle.workflow_app is workflow_app
    assert bundle.workflows_enabled is True


@pytest.mark.parametrize("option", ["parameter", "settings"], ids=["enable_workflows", "settings"])
def test_a_workflow_app_with_the_surface_disabled_is_refused(
    stub_pool: _StubPool, option: str
) -> None:
    """A WorkflowApp whose pages and action routes are never registered could
    never be reached: the contradiction fails closed at construction."""
    kwargs: dict[str, Any] = {"workflow_app": object()}
    if option == "parameter":
        kwargs["enable_workflows"] = False
    else:
        kwargs["settings"] = _loaded_settings(TASKQ_ADMIN_UI_WORKFLOWS_ENABLED="false")

    with pytest.raises(ValueError, match="workflow_app was supplied"):
        create_router(stub_pool, **kwargs)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.


def test_a_disabled_workflow_surface_unregisters_its_routes(
    make_app: Callable[..., Any],
) -> None:
    """Every workflow path answers 404 as an unmounted route does, while the
    per-job progress routes (not workflow surface) keep serving."""
    run_id = UUID("00000000-0000-0000-0000-0000000000aa")
    client = make_app(pool=_scripted_progress_pool("taskq", progress_seq=2), enable_workflows=False)

    for method, path in (
        ("GET", "/workflows"),
        ("GET", f"/workflows/{run_id}"),
        ("GET", f"/api/runs/{run_id}/stream"),
        ("POST", f"/api/runs/{run_id}/cancel"),
        ("GET", f"/api/flow/{run_id}/progress/stream"),
    ):
        assert client.request(method, path).status_code == 404, (
            f"{method} {path} is still served with workflows disabled"
        )

    state = client.get(f"/jobs/api/job/{_PROGRESS_JOB_ID}/state")
    assert state.status_code == 200
    assert state.json()["progress_seq"] == 2


async def test_a_disabled_workflow_surface_keeps_the_per_job_progress_stream() -> None:
    """The workflow opt-out does not disable an ordinary job's own live progress."""
    redis = _ProgressRedis()
    bundle = create_router(
        _scripted_progress_pool("taskq", progress_seq=2),  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
        redis_client=redis,  # pyright: ignore[reportArgumentType]  # Why: duck-typed Redis double.
        enable_workflows=False,
    )
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)

    status = await open_sse_stream(app, f"/jobs/api/job/{_PROGRESS_JOB_ID}/progress/stream")

    assert status == 200
    assert redis.pubsub_instance.subscribed_channels == [
        progress_channel("taskq", _PROGRESS_JOB_ID)
    ]
