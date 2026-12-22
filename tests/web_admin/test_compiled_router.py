"""Behavioural proof for the compile-once admin router and per-app binding.

The suite drives the public ``compile_admin_router`` and ``AdminBlueprint``
surfaces through real ASGI requests: one compiled route table shared by
isolated apps, fail-closed behaviour before setup, the frozen-router guard,
and the lifecycle of setup, replacement, and teardown.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import typing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
import structlog.testing
import structlog.types

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request, WebSocket
from fastapi.routing import APIRoute, iter_route_contexts
from fastapi.testclient import TestClient
from starlette.responses import PlainTextResponse

from taskq import TaskQ
from taskq._fire_policy import ActorFirePolicy
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.settings import TaskQSettings
from taskq.testing.assertions import wait_for_condition
from taskq.web.admin import (
    AdminBlueprint,
    AdminBundle,
    AdminPoolUnavailableError,
    compile_admin_router,
    create_router,
    setup_admin_state,
    teardown_admin_state,
)
from taskq.web.admin._state import _ADMIN_STATE_ATTRS  # pyright: ignore[reportPrivateUsage]  # Why: teardown's canonical state inventory is the contract under test.
from tests._sse_asgi import open_sse_stream, settled_sse_shutdown_watcher

from . import RENDER_ONLY_SCRIPTS, CheckoutRecordingPool, RedisProbe, StubBackend, StubPool
from ._fixtures import (
    PROGRESS_JOB_ID,
    StubPubSubRedis,
    postgres_backend_for_pool,
    scripted_progress_pool,
)

pytestmark = [pytest.mark.fastapi]

_PROGRESS_STATE_PATH = f"/admin/jobs/api/job/{PROGRESS_JOB_ID}/state"
_PROGRESS_STREAM_PATH = f"/admin/jobs/api/job/{PROGRESS_JOB_ID}/progress/stream"


def _dev_settings(**values: str) -> TaskQSettings:
    """A loaded dev settings instance stated by the test."""
    return TaskQSettings.load_from_dict({"TASKQ_ENVIRONMENT": "dev", **values})


def _route_table(router: APIRouter) -> list[tuple[str, tuple[str, ...], str, bool]]:
    """Every route's path, methods, name, and schema flag in dispatch order."""
    rows: list[tuple[str, tuple[str, ...], str, bool]] = []
    for route in router.routes:
        if isinstance(route, APIRoute):
            rows.append(
                (
                    route.path,
                    tuple(sorted(route.methods or ())),
                    route.name or "",
                    route.include_in_schema,
                )
            )
            continue
        for context in iter_route_contexts((route,)):
            rows.append(
                (
                    context.path,
                    tuple(sorted(context.methods or ())),
                    context.name or "",
                    context.include_in_schema,
                )
            )
    return rows


def _allow_everyone() -> None:
    return None


def _cookie_names(response: httpx.Response) -> list[str]:
    return [line.split("=", 1)[0] for line in response.headers.get_list("set-cookie")]


def _mounted_blueprint_app(
    blueprint: AdminBlueprint,
    *,
    pool: Any,
) -> tuple[FastAPI, AdminBundle]:
    """Bind *blueprint* once and mount the bundle on a fresh app."""
    bundle = blueprint.bind(pool, settings=_dev_settings())
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix=blueprint.base_path)
    return app, bundle


# -- Compile-once public contract --


@pytest.mark.parametrize("enable_workflows", [True, False], ids=["workflows-on", "workflows-off"])
@pytest.mark.parametrize("include_in_schema", [False, True], ids=["schema-off", "schema-on"])
def test_compiled_route_table_matches_create_router(
    enable_workflows: bool, include_in_schema: bool
) -> None:
    """Both assembly paths compile the same route table in the same order."""
    blueprint = compile_admin_router(
        enable_workflows=enable_workflows,
        base_path="/admin",
        include_in_schema=include_in_schema,
    )
    bound = blueprint.bind(StubPool(), settings=_dev_settings())
    legacy = create_router(
        StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        enable_workflows=enable_workflows,
        base_path="/admin",
        include_in_schema=include_in_schema,
        settings=_dev_settings(),
    )

    compiled_table = _route_table(bound.router)
    assert compiled_table == _route_table(legacy.router)
    assert len(compiled_table) == (58 if enable_workflows else 45)


def test_compile_admin_router_reads_no_settings_or_environment(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Compilation never loads settings, reads the environment, or warns.

    The environment is left unloadable and production-labelled, so any
    settings read or auth gate during compilation would fail loudly.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "not-a-number")
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "invalid-schema")

    blueprint = compile_admin_router(enable_workflows=True)

    assert blueprint.workflows_enabled is True
    assert blueprint.auth_required is False
    assert structlog_capture == []


def test_compile_and_bind_signatures_match_the_public_contract() -> None:
    """The 7 compile-time and 14 bind-time parameters are the public shape."""
    compile_signature = inspect.signature(compile_admin_router)
    compile_parameters = list(compile_signature.parameters.values())
    assert [parameter.name for parameter in compile_parameters] == [
        "enable_workflows",
        "auth_dependency",
        "dependencies",
        "extra_form_fields",
        "base_path",
        "include_in_schema",
        "redirect_bare_prefix",
    ]
    assert all(parameter.kind is inspect.Parameter.KEYWORD_ONLY for parameter in compile_parameters)
    assert compile_signature.parameters["enable_workflows"].default is inspect.Parameter.empty
    assert typing.get_type_hints(compile_admin_router)["enable_workflows"] is bool

    bind_parameters = inspect.signature(AdminBlueprint.bind).parameters
    assert list(bind_parameters) == [
        "self",
        "pg_pool",
        "schema",
        "redis_client",
        "backend",
        "rate_limit_registry",
        "actor_fire_policies",
        "session_verifier",
        "workflow_app",
        "login_url",
        "login_next_param",
        "home_url",
        "client",
        "stream_pool",
        "settings",
    ]
    assert bind_parameters["pg_pool"].kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
    assert all(
        bind_parameters[name].kind is inspect.Parameter.KEYWORD_ONLY
        for name in list(bind_parameters)[2:]
    )

    create_parameters = inspect.signature(create_router).parameters
    assert len(create_parameters) == 21
    assert "blueprint" not in create_parameters

    blueprint = compile_admin_router(enable_workflows=True)
    assert not hasattr(blueprint, "router")
    with pytest.raises((AttributeError, TypeError)):
        blueprint.base_path = "/other"  # type: ignore[misc]  # Why: the frozen dataclass contract is what this pins.


def test_blueprint_binds_share_one_frozen_router_and_keep_route_objects_stable() -> None:
    """One compiled router is reused by every bind, and no step mutates it."""
    blueprint = compile_admin_router(enable_workflows=True, base_path="/admin")
    pool_a = scripted_progress_pool("taskq", progress_seq=1)
    pool_b = scripted_progress_pool("taskq", progress_seq=2)
    first = blueprint.bind(pool_a, settings=_dev_settings())
    second = blueprint.bind(pool_b, settings=_dev_settings())

    assert first is not second
    assert first.router is second.router
    assert first.templates is not second.templates
    assert first.db_clock_offset is not second.db_clock_offset
    assert first.redis_health_cache is not second.redis_health_cache
    assert first.fleet_snapshot_memo is not second.fleet_snapshot_memo

    routes_before = tuple(first.router.routes)
    ids_before = tuple(id(route) for route in routes_before)
    assert tuple(second.router.routes) == routes_before
    assert tuple(id(route) for route in second.router.routes) == ids_before

    app_a = FastAPI()
    app_b = FastAPI()
    for app, bundle in ((app_a, first), (app_b, second)):
        setup_admin_state(app, bundle)
        app.include_router(bundle.router, prefix="/admin")

    async def drive() -> int:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app_a), base_url="http://alpha"
        ) as client:
            response = await client.get(_PROGRESS_STATE_PATH)
            return response.status_code

    assert asyncio.run(drive()) == 200
    assert tuple(first.router.routes) == routes_before
    assert tuple(id(route) for route in first.router.routes) == ids_before
    assert tuple(id(route) for route in second.router.routes) == ids_before
    assert first.router is second.router


def test_frozen_blueprint_router_refuses_mutation_and_create_router_stays_mutable(
    tmp_path: Path,
) -> None:
    """A shared compiled router refuses every public mutator with both remedies."""
    blueprint = compile_admin_router(enable_workflows=True, base_path="/admin")
    bundle = blueprint.bind(StubPool(), settings=_dev_settings())
    routes_before = tuple(bundle.router.routes)
    startup_before = tuple(bundle.router.on_startup)
    shutdown_before = tuple(bundle.router.on_shutdown)

    def host_route() -> dict[str, bool]:
        return {"host": True}

    def plain_route(_request: Request) -> PlainTextResponse:
        return PlainTextResponse("plain")

    async def ws_endpoint(_websocket: WebSocket) -> None:
        return None

    def startup_hook() -> None:
        return None

    mounted_app = FastAPI()

    @mounted_app.get("/ok")
    def mounted_ok() -> dict[str, bool]:
        return {"mounted": True}

    with pytest.raises(RuntimeError, match="APIRouter") as raised:
        bundle.router.add_api_route("/host", host_route)
    message = str(raised.value)
    assert "APIRouter" in message
    assert "create_router()" in message

    with pytest.raises(RuntimeError, match=r"create_router\(\)"):
        bundle.router.include_router(APIRouter())

    with pytest.raises(RuntimeError, match="APIRouter"):

        @bundle.router.get("/decorated")
        def decorated() -> dict[str, bool]:
            return {"decorated": True}

    with pytest.raises(RuntimeError, match="APIRouter"):
        bundle.router.add_route("/plain", plain_route, methods=["GET"], include_in_schema=False)

    with pytest.raises(RuntimeError, match="APIRouter"):

        @bundle.router.route("/starlette-route", methods=["GET"])
        def route_handler(_request: Request) -> PlainTextResponse:
            return PlainTextResponse("route")

    with pytest.raises(RuntimeError, match="APIRouter"):
        bundle.router.add_websocket_route("/ws-plain", ws_endpoint)

    with pytest.raises(RuntimeError, match="APIRouter"):

        @bundle.router.websocket_route("/ws-route")
        async def ws_route(_websocket: WebSocket) -> None:
            return None

    with pytest.raises(RuntimeError, match="APIRouter"):
        bundle.router.add_api_websocket_route("/api-ws", ws_endpoint)

    with pytest.raises(RuntimeError, match="APIRouter"):

        @bundle.router.websocket("/ws-decorated")
        async def ws_decorated(_websocket: WebSocket) -> None:
            return None

    with pytest.raises(RuntimeError, match="APIRouter"):
        bundle.router.mount("/mounted", mounted_app)

    with pytest.raises(RuntimeError, match="APIRouter"):
        bundle.router.host("extra.example", mounted_app)

    if hasattr(bundle.router, "frontend"):
        with pytest.raises(RuntimeError, match="APIRouter"):
            bundle.router.frontend("/spa", directory=tmp_path, check_dir=False)

    with pytest.raises(RuntimeError, match="APIRouter"):
        bundle.router.add_event_handler("startup", startup_hook)

    with (
        pytest.warns(DeprecationWarning, match="on_event is deprecated"),
        pytest.raises(RuntimeError, match="APIRouter"),
    ):
        bundle.router.on_event("startup")(startup_hook)  # pyright: ignore[reportDeprecated]  # Why: the frozen contract covers this public decorator while FastAPI still exposes it.

    assert tuple(bundle.router.routes) == routes_before
    assert tuple(bundle.router.on_startup) == startup_before
    assert tuple(bundle.router.on_shutdown) == shutdown_before

    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    with TestClient(app) as client:
        assert client.get("/admin/static/admin.css").status_code == 200

    second = blueprint.bind(StubPool(), settings=_dev_settings())
    second_app = FastAPI()
    setup_admin_state(second_app, second)
    second_app.include_router(second.router, prefix="/admin")
    with TestClient(second_app) as second_client:
        assert second_client.get("/admin/plain").status_code == 404
        assert second_client.get("/admin/starlette-route").status_code == 404
        assert second_client.get("/admin/mounted/ok").status_code == 404

    legacy = create_router(StubPool(), base_path="/admin", settings=_dev_settings())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    legacy.router.add_api_route("/host", host_route)
    legacy.router.add_route("/plain", plain_route, methods=["GET"], include_in_schema=False)
    legacy_app = FastAPI()
    setup_admin_state(legacy_app, legacy)
    legacy_app.include_router(legacy.router, prefix="/admin")
    with TestClient(legacy_app) as legacy_client:
        assert legacy_client.get("/admin/host").status_code == 200
        assert legacy_client.get("/admin/plain").status_code == 200


def test_compile_validates_structural_parameters_before_a_blueprint_exists() -> None:
    """Invalid compile-time inputs fail at compile with the factory's errors."""
    with pytest.raises(TypeError, match="Depends"):
        compile_admin_router(
            enable_workflows=True,
            dependencies=[lambda: None],  # type: ignore[list-item]  # Why: the runtime guard is what this pins.
        )
    with pytest.raises(TypeError, match="bare str"):
        compile_admin_router(
            enable_workflows=True,
            extra_form_fields="host_field",  # type: ignore[arg-type]  # Why: same runtime guard.
        )
    with pytest.raises(ValueError, match="extra_form_fields"):
        compile_admin_router(enable_workflows=True, extra_form_fields=["bad name"])
    with pytest.raises(ValueError, match="invalid base_path for redirect_bare_prefix"):
        compile_admin_router(
            enable_workflows=True, base_path="//evil.example", redirect_bare_prefix=True
        )


# -- Structural behaviour through HTTP --


def test_blueprint_runs_auth_then_host_dependencies_on_dynamic_routes_only() -> None:
    """Authentication precedes host dependencies; static assets run neither."""
    events: list[str] = []

    def allow_auth() -> None:
        events.append("auth")

    async def guard(request: Request) -> None:
        events.append(f"host:{getattr(request.state, '_taskq_auth_passed', False)}")

    blueprint = compile_admin_router(
        enable_workflows=True,
        auth_dependency=allow_auth,
        dependencies=[Depends(guard)],
        base_path="/admin",
    )
    app, _bundle = _mounted_blueprint_app(blueprint, pool=StubPool())
    client = TestClient(app)

    assert client.get("/admin/static/admin.css").status_code == 200
    assert events == []
    assert client.get("/admin/queues").status_code == 200
    assert events == ["auth", "host:True"]


def test_blueprint_extra_form_fields_widen_the_strict_bulk_allowlist() -> None:
    """The compiled allowlist is the one the bulk route enforces."""
    token = "csrf-token-for-test"
    declared_blueprint = compile_admin_router(
        enable_workflows=True,
        base_path="/admin",
        extra_form_fields=("host_marker",),
    )
    assert declared_blueprint.extra_form_fields == frozenset({"host_marker"})
    undeclared_blueprint = compile_admin_router(enable_workflows=True, base_path="/admin")
    settings = _dev_settings(
        TASKQ_ADMIN_ACTIONS_ENABLED="true",
        TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL="true",
        TASKQ_ADMIN_UI_SECURE_COOKIES="false",
    )

    def post_bulk_cancel(blueprint: AdminBlueprint) -> Any:
        bundle = blueprint.bind(StubPool(), settings=settings)
        app = FastAPI()
        setup_admin_state(app, bundle)
        app.include_router(bundle.router, prefix="/admin")
        client = TestClient(app)
        client.cookies.set("taskq_csrf_token", token)
        return client.post(
            "/admin/jobs/bulk-cancel",
            data={"csrf_token": token, "queue": "default", "host_marker": "value"},
        )

    accepted = post_bulk_cancel(declared_blueprint)
    refused = post_bulk_cancel(undeclared_blueprint)

    assert accepted.status_code == 422, accepted.text[:200]
    assert "host_marker" not in accepted.text
    assert refused.status_code == 400, refused.text[:200]
    assert "host_marker" in refused.json()["detail"]


def test_blueprint_workflow_surface_is_fixed_at_compile_time() -> None:
    """Workflow routes come from the compile-time boolean, never bound settings."""
    disabled = compile_admin_router(enable_workflows=False, base_path="/admin")
    with pytest.raises(ValueError, match="workflow_app was supplied"):
        disabled.bind(StubPool(), settings=_dev_settings(), workflow_app=object())

    pool = scripted_progress_pool("taskq", progress_seq=1)
    disabled_bundle = disabled.bind(pool, settings=_dev_settings())
    disabled_app = FastAPI()
    setup_admin_state(disabled_app, disabled_bundle)
    disabled_app.include_router(disabled_bundle.router, prefix="/admin")
    disabled_client = TestClient(disabled_app)
    for path in (
        "/admin/workflows",
        "/admin/workflows/00000000-0000-0000-0000-000000000000",
        "/admin/api/runs/00000000-0000-0000-0000-000000000000/stream",
    ):
        assert disabled_client.get(path).status_code == 404, path
    assert disabled_client.get("/admin/queues").status_code == 200
    assert disabled_client.get(_PROGRESS_STATE_PATH).status_code == 200

    enabled = compile_admin_router(enable_workflows=True, base_path="/admin")
    workflow_pool = StubPool(
        scripts={
            **RENDER_ONLY_SCRIPTS,
            "LEFT JOIN LATERAL": [],
        }
    )
    settings_cannot_disable = enabled.bind(
        workflow_pool,
        settings=_dev_settings(TASKQ_ADMIN_UI_WORKFLOWS_ENABLED="false"),
    )
    assert settings_cannot_disable.workflows_enabled is True
    enabled_app = FastAPI()
    setup_admin_state(enabled_app, settings_cannot_disable)
    enabled_app.include_router(settings_cannot_disable.router, prefix="/admin")
    assert TestClient(enabled_app).get("/admin/workflows").status_code == 200


def test_blueprint_base_path_and_bare_prefix_redirect_behave_like_the_factory() -> None:
    """The compiled base path drives URLs and the bare-prefix redirect."""
    blueprint = compile_admin_router(
        enable_workflows=True,
        base_path="/admin",
        redirect_bare_prefix=True,
    )
    app, _bundle = _mounted_blueprint_app(blueprint, pool=StubPool())
    client = TestClient(app, follow_redirects=False)

    bare = client.get("/admin")
    assert bare.status_code == 307
    assert bare.headers["location"] == "/admin/"
    assert bare.headers["x-frame-options"] == "DENY"

    with_query = client.get("/admin?status=running")
    assert with_query.status_code == 307
    assert with_query.headers["location"] == "/admin/?status=running"

    bad_query = client.get("/admin?x=%0d")
    assert bad_query.status_code == 400
    assert bad_query.headers["x-frame-options"] == "DENY"

    assert client.get("/admin/queues").status_code == 200
    assert app.state.taskq_templates.globals["base_path"] == "/admin"


@pytest.mark.parametrize("include_in_schema", [False, True], ids=["schema-off", "schema-on"])
def test_blueprint_include_in_schema_controls_openapi_membership(
    include_in_schema: bool,
) -> None:
    """The compile-time schema flag covers admin and nested progress routes."""
    blueprint = compile_admin_router(
        enable_workflows=True,
        base_path="/admin",
        include_in_schema=include_in_schema,
    )
    app, _bundle = _mounted_blueprint_app(blueprint, pool=StubPool())

    paths = TestClient(app).get("/openapi.json").json()["paths"]

    assert ("/admin/queues" in paths) is include_in_schema
    progress_path = "/admin/jobs/api/job/{job_id}/state"
    assert (progress_path in paths) is include_in_schema


# -- Two-app isolation from one blueprint --


def test_two_apps_keep_their_own_inclusion_dependencies() -> None:
    """Each host's inclusion-time dependencies run only for that host."""
    blueprint = compile_admin_router(enable_workflows=True, base_path="/admin")
    calls: list[str] = []

    def mark_host(marker: str) -> Any:
        def mark() -> None:
            calls.append(marker)

        return Depends(mark)

    apps: list[FastAPI] = []
    for marker in ("alpha", "beta"):
        bundle = blueprint.bind(StubPool(), settings=_dev_settings())
        app = FastAPI()
        setup_admin_state(app, bundle)
        app.include_router(bundle.router, prefix="/admin", dependencies=[mark_host(marker)])
        apps.append(app)

    for app in apps:
        assert TestClient(app).get("/admin/queues").status_code == 200

    assert calls == ["alpha", "beta"]


def test_two_apps_bound_from_one_blueprint_keep_every_bound_resource_isolated() -> None:
    """Each bind publishes its own resources and its own template environment."""
    blueprint = compile_admin_router(
        enable_workflows=True,
        auth_dependency=_allow_everyone,
        base_path="/admin",
    )
    pool_a = scripted_progress_pool("alpha_schema", progress_seq=1)
    pool_b = scripted_progress_pool("beta_schema", progress_seq=2)
    registry_a = RateLimitRegistry()
    registry_b = RateLimitRegistry()
    backend_a = StubBackend()
    backend_b = StubBackend()
    redis_a = RedisProbe(reachable=True)
    redis_b = RedisProbe(reachable=False)
    policies_a = {"cleanup": ActorFirePolicy(singleton=True)}
    policies_b = {"other": ActorFirePolicy(singleton=False)}
    workflow_a = object()
    workflow_b = object()

    async def verifier_a(_request: Request) -> bool:
        return True

    async def verifier_b(_request: Request) -> bool:
        return True

    settings_a = _dev_settings(
        TASKQ_SCHEMA_NAME="alpha_schema",
        TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS="7.5",
        TASKQ_ADMIN_UI_FRAME_ANCESTORS="self",
        TASKQ_ADMIN_UI_SECURE_COOKIES="true",
    )
    settings_b = _dev_settings(
        TASKQ_SCHEMA_NAME="beta_schema",
        TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS="1.5",
        TASKQ_ADMIN_UI_FRAME_ANCESTORS="none",
        TASKQ_ADMIN_UI_SECURE_COOKIES="false",
    )
    bundle_a = blueprint.bind(
        pool_a,
        schema="alpha_schema",
        redis_client=redis_a,
        backend=backend_a,
        rate_limit_registry=registry_a,
        actor_fire_policies=policies_a,
        session_verifier=verifier_a,
        workflow_app=workflow_a,
        login_url="/login-a",
        home_url="/home-a",
        stream_pool=StubPool(),
        settings=settings_a,
    )
    bundle_b = blueprint.bind(
        pool_b,
        schema="beta_schema",
        redis_client=redis_b,
        backend=backend_b,
        rate_limit_registry=registry_b,
        actor_fire_policies=policies_b,
        session_verifier=verifier_b,
        workflow_app=workflow_b,
        login_url="/login-b",
        home_url="/home-b",
        stream_pool=StubPool(),
        settings=settings_b,
    )
    assert bundle_a.router is bundle_b.router

    app_a = FastAPI()
    app_b = FastAPI()
    setup_admin_state(app_a, bundle_a)
    setup_admin_state(app_b, bundle_b)
    app_a.include_router(bundle_a.router, prefix="/admin")
    app_b.include_router(bundle_b.router, prefix="/admin")

    for key, expected_a, expected_b in (
        ("taskq_pg_pool", pool_a, pool_b),
        ("taskq_schema", "alpha_schema", "beta_schema"),
        ("taskq_redis_client", redis_a, redis_b),
        ("taskq_backend", backend_a, backend_b),
        ("taskq_rate_limit_registry", registry_a, registry_b),
        ("taskq_actor_fire_policies", policies_a, policies_b),
        ("taskq_session_verifier", verifier_a, verifier_b),
        ("taskq_workflow_app", workflow_a, workflow_b),
        ("taskq_settings", settings_a, settings_b),
    ):
        assert getattr(app_a.state, key) is expected_a, key
        assert getattr(app_b.state, key) is expected_b, key
    assert app_a.state.taskq_stream_pool is bundle_a.stream_pool
    assert app_b.state.taskq_stream_pool is bundle_b.stream_pool
    assert app_a.state.taskq_stream_pool is not app_b.state.taskq_stream_pool
    assert app_a.state.taskq_runtime_state is not app_b.state.taskq_runtime_state
    assert app_a.state.taskq_db_clock_offset is bundle_a.db_clock_offset
    assert app_b.state.taskq_db_clock_offset is bundle_b.db_clock_offset
    assert bundle_a.db_clock_offset is not bundle_b.db_clock_offset
    assert app_a.state.taskq_redis_health_cache is bundle_a.redis_health_cache
    assert app_b.state.taskq_redis_health_cache is bundle_b.redis_health_cache
    assert bundle_a.redis_health_cache is not bundle_b.redis_health_cache
    assert app_a.state.taskq_fleet_snapshot_memo is bundle_a.fleet_snapshot_memo
    assert app_b.state.taskq_fleet_snapshot_memo is bundle_b.fleet_snapshot_memo
    assert bundle_a.fleet_snapshot_memo is not bundle_b.fleet_snapshot_memo
    assert app_a.state.taskq_templates.globals["poll_interval_ms"] == 7500
    assert app_b.state.taskq_templates.globals["poll_interval_ms"] == 1500
    assert app_a.state.taskq_templates.globals["base_path"] == "/admin"
    assert app_b.state.taskq_templates.globals["base_path"] == "/admin"

    bundle_a.db_clock_offset.seconds = 300.0
    bundle_b.db_clock_offset.seconds = 0.0
    bundle_a.db_clock_offset.expires_at = float("inf")
    bundle_b.db_clock_offset.expires_at = float("inf")
    now = datetime.now(UTC) - timedelta(seconds=5)
    time_ago_a: Any = bundle_a.templates.filters["time_ago"]
    time_ago_b: Any = bundle_b.templates.filters["time_ago"]
    assert time_ago_a(now) == "5 minutes ago"
    assert time_ago_b(now) == "5 seconds ago"

    async def read_modes() -> tuple[bool, bool]:
        async with (
            settled_sse_shutdown_watcher(),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app_a), base_url="http://alpha"
            ) as client_a,
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app_b), base_url="http://beta"
            ) as client_b,
        ):
            mode_a = await client_a.get("/admin/sse/mode")
            mode_b = await client_b.get("/admin/sse/mode")
            assert mode_a.status_code == 200 and mode_b.status_code == 200
            return bool(mode_a.json()["realtime"]), bool(mode_b.json()["realtime"])

    assert asyncio.run(read_modes()) == (True, False)


def test_two_apps_bound_from_one_blueprint_keep_their_own_login_and_home_targets() -> None:
    """Pre-auth refusals use each app's bound redirect settings."""

    async def refuse(request: Request) -> None:
        if request.headers.get("x-deny") == "forbidden":
            raise HTTPException(status_code=403, detail="Forbidden")
        raise HTTPException(status_code=401, detail="Unauthorized")

    blueprint = compile_admin_router(
        enable_workflows=True,
        auth_dependency=refuse,
        base_path="/admin",
    )
    bundle_a = blueprint.bind(
        StubPool(),
        login_url="/login-a",
        login_next_param="next",
        home_url="/home-a",
        settings=_dev_settings(),
    )
    bundle_b = blueprint.bind(
        StubPool(),
        login_url="/login-b",
        login_next_param="return",
        home_url="/home-b",
        settings=_dev_settings(),
    )
    app_a = FastAPI()
    app_b = FastAPI()
    for app, bundle in ((app_a, bundle_a), (app_b, bundle_b)):
        setup_admin_state(app, bundle)
        app.include_router(bundle.router, prefix="/admin")

    client_a = TestClient(app_a, follow_redirects=False)
    client_b = TestClient(app_b, follow_redirects=False)

    redirect_a = client_a.get("/admin/queues", headers={"Accept": "text/html"})
    redirect_b = client_b.get("/admin/queues", headers={"Accept": "text/html"})
    assert redirect_a.status_code == 302
    assert redirect_b.status_code == 302
    assert redirect_a.headers["location"] == "/login-a?next=%2Fadmin%2Fqueues"
    assert redirect_b.headers["location"] == "/login-b?return=%2Fadmin%2Fqueues"

    forbidden_a = client_a.get(
        "/admin/queues", headers={"Accept": "text/html", "x-deny": "forbidden"}
    )
    forbidden_b = client_b.get(
        "/admin/queues", headers={"Accept": "text/html", "x-deny": "forbidden"}
    )
    assert forbidden_a.status_code == 403
    assert forbidden_b.status_code == 403
    assert 'href="/home-a"' in forbidden_a.text
    assert 'href="/home-b"' not in forbidden_a.text
    assert 'href="/home-b"' in forbidden_b.text
    assert 'href="/home-a"' not in forbidden_b.text


async def test_two_bound_apps_keep_nested_session_verifiers_isolated() -> None:
    """Each app's own session verifier gates its own nested progress stream."""

    async def deny(_request: Request) -> bool:
        return False

    async def allow(_request: Request) -> bool:
        return True

    blueprint = compile_admin_router(enable_workflows=True, base_path="/admin")
    bundle_a = blueprint.bind(
        scripted_progress_pool("taskq", progress_seq=1),
        redis_client=StubPubSubRedis(),
        session_verifier=deny,
        settings=_dev_settings(),
    )
    bundle_b = blueprint.bind(
        scripted_progress_pool("taskq", progress_seq=2),
        redis_client=StubPubSubRedis(),
        session_verifier=allow,
        settings=_dev_settings(),
    )
    app_a = FastAPI()
    app_b = FastAPI()
    for app, bundle in ((app_a, bundle_a), (app_b, bundle_b)):
        setup_admin_state(app, bundle)
        app.include_router(bundle.router, prefix="/admin")

    frames_a: list[str] = []
    frames_b: list[str] = []
    status_a = await open_sse_stream(app_a, _PROGRESS_STREAM_PATH, frames=frames_a)
    status_b = await open_sse_stream(app_b, _PROGRESS_STREAM_PATH, frames=frames_b)

    assert (status_a, status_b) == (200, 200)
    assert "data:" not in "".join(frames_a)
    assert "data:" in "".join(frames_b)
    # The refused stream released its permit: the next stream on the same app opens.
    assert await open_sse_stream(app_a, _PROGRESS_STREAM_PATH) == 200


async def test_two_bound_apps_revoke_mid_stream_independently() -> None:
    """One app's verifier can revoke its live stream while the other keeps streaming."""
    blueprint = compile_admin_router(enable_workflows=True, base_path="/admin")
    allow_alpha = {"value": True}

    async def verifier_alpha(_request: Request) -> bool:
        return allow_alpha["value"]

    async def verifier_beta(_request: Request) -> bool:
        return True

    redis_alpha = StubPubSubRedis()
    redis_beta = StubPubSubRedis()
    bundle_alpha = blueprint.bind(
        scripted_progress_pool("taskq", progress_seq=1),
        redis_client=redis_alpha,
        session_verifier=verifier_alpha,
        settings=_dev_settings(),
    )
    bundle_beta = blueprint.bind(
        scripted_progress_pool("taskq", progress_seq=2),
        redis_client=redis_beta,
        session_verifier=verifier_beta,
        settings=_dev_settings(),
    )
    app_alpha = FastAPI()
    app_beta = FastAPI()
    for app, bundle in ((app_alpha, bundle_alpha), (app_beta, bundle_beta)):
        setup_admin_state(app, bundle)
        app.include_router(bundle.router, prefix="/admin")

    def envelope(seq: int, marker: str) -> str:
        return json.dumps(
            {
                "kind": "progress",
                "job_id": str(PROGRESS_JOB_ID),
                "actor": "test_actor",
                "ts": datetime.now(UTC).isoformat(),
                "seq": seq,
                "status": "running",
                "step": marker,
                "percent": 50,
                "terminal": False,
            }
        )

    async with settled_sse_shutdown_watcher():
        frames_alpha: list[str] = []
        frames_beta: list[str] = []
        opened_alpha = asyncio.Event()
        opened_beta = asyncio.Event()
        release_alpha = asyncio.Event()
        release_beta = asyncio.Event()
        held_alpha = asyncio.create_task(
            open_sse_stream(
                app_alpha,
                _PROGRESS_STREAM_PATH,
                hold_until=release_alpha,
                opened=opened_alpha,
                frames=frames_alpha,
                settle_watcher=False,
            )
        )
        held_beta = asyncio.create_task(
            open_sse_stream(
                app_beta,
                _PROGRESS_STREAM_PATH,
                hold_until=release_beta,
                opened=opened_beta,
                frames=frames_beta,
                settle_watcher=False,
            )
        )
        try:
            await asyncio.wait_for(opened_alpha.wait(), timeout=5.0)
            await asyncio.wait_for(opened_beta.wait(), timeout=5.0)
            allow_alpha["value"] = False
            redis_alpha.pubsub_instance.queue_message(envelope(10, "alpha-revoked-marker"))
            redis_beta.pubsub_instance.queue_message(envelope(10, "beta-live-marker"))

            assert await asyncio.wait_for(held_alpha, timeout=5.0) == 200
            await wait_for_condition(
                lambda: "beta-live-marker" in "".join(frames_beta),
                description="the beta app's stream keeps delivering after alpha is revoked",
            )
            assert "alpha-revoked-marker" not in "".join(frames_alpha)
            assert not held_beta.done()
        finally:
            release_alpha.set()
            release_beta.set()
            await asyncio.gather(held_alpha, held_beta)


# -- Bind validation and warning ownership --


def test_bind_validates_runtime_inputs_like_the_factory() -> None:
    """The 14 bind-time inputs enforce the same validation contracts."""
    blueprint = compile_admin_router(enable_workflows=True, base_path="/admin")
    client = TaskQ(pool=StubPool(), schema="taskq")  # type: ignore[arg-type]  # Why: duck-typed pool at construction.

    with pytest.raises(ValueError, match="client= supplies its own backend"):
        blueprint.bind(StubPool(), client=client, backend=StubBackend(), settings=_dev_settings())

    with pytest.raises(ValueError, match="does not match the admin schema"):
        blueprint.bind(
            StubPool(),
            backend=postgres_backend_for_pool(StubPool(), "other_schema"),
            settings=_dev_settings(),
        )

    with pytest.raises(ValueError, match="invalid login_url"):
        blueprint.bind(StubPool(), login_url="https://evil.example/login", settings=_dev_settings())

    with pytest.raises(ValueError, match="never ran a load"):
        blueprint.bind(StubPool(), settings=TaskQSettings())
    with pytest.raises(TypeError, match="loaded TaskQSettings"):
        blueprint.bind(StubPool(), settings=object())  # type: ignore[arg-type]  # Why: the runtime type guard is what this pins.
    with pytest.raises(ValueError, match="admin_ui_polling_intervall"):
        blueprint.bind(StubPool(), settings={"admin_ui_polling_intervall": "3.5"})

    mapped = blueprint.bind(StubPool(), settings={"admin_ui_polling_interval_seconds": "3.5"})
    assert mapped.templates.globals["poll_interval_ms"] == 3500
    explicit = blueprint.bind(
        StubPool(), schema="explicit_schema", settings={"schema_name": "invalid schema"}
    )
    assert explicit.schema == "explicit_schema"
    client_with_schema = TaskQ(pool=StubPool(), schema="embedder_schema")  # type: ignore[arg-type]  # Why: duck-typed pool at construction.
    inherited = blueprint.bind(StubPool(), client=client_with_schema, settings=_dev_settings())
    assert inherited.schema == "embedder_schema"
    assert inherited.client is client_with_schema
    with pytest.raises(ValueError, match="does not match the TaskQ client's schema"):
        blueprint.bind(
            StubPool(),
            client=client_with_schema,
            schema="other_schema",
            settings=_dev_settings(),
        )
    override_pool = StubPool()
    override = blueprint.bind(override_pool, client=client_with_schema, settings=_dev_settings())
    assert override.pg_pool is override_pool

    primary = StubPool()
    dedicated = StubPool()
    shared = blueprint.bind(primary, stream_pool=primary, settings=_dev_settings())
    distinct = blueprint.bind(primary, stream_pool=dedicated, settings=_dev_settings())
    assert shared.stream_pool is None
    assert distinct.stream_pool is dedicated


def test_bind_warns_once_per_bundle_for_unwired_actor_fire_policies(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Each bound bundle discloses its own missing actor fire policies once."""
    blueprint = compile_admin_router(enable_workflows=True, base_path="/admin")

    first = blueprint.bind(StubPool(), backend=StubBackend(), settings=_dev_settings())
    second = blueprint.bind(StubPool(), backend=StubBackend(), settings=_dev_settings())

    events = [
        event
        for event in structlog_capture
        if event.get("event") == "admin-ui-no-actor-fire-policies"
    ]
    assert len(events) == 2
    assert first is not second


def test_bind_derives_session_verifier_and_warns_once_per_bind(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """An auth dependency without a verifier warns on every bind; a derived or
    explicit verifier is silent."""

    async def explicit_verifier(_request: Request) -> bool:
        return True

    def third_party_auth() -> None:
        return None

    blueprint = compile_admin_router(enable_workflows=True, auth_dependency=third_party_auth)
    first = blueprint.bind(StubPool(), settings=_dev_settings())
    second = blueprint.bind(StubPool(), settings=_dev_settings())
    assert first.session_verifier is None
    assert second.session_verifier is None
    events = [
        event["event"]
        for event in structlog_capture
        if event.get("event")
        in {"admin-sse-no-session-verifier", "progress-stream-no-session-verifier"}
    ]
    assert events == [
        "admin-sse-no-session-verifier",
        "progress-stream-no-session-verifier",
        "admin-sse-no-session-verifier",
        "progress-stream-no-session-verifier",
    ]

    with structlog.testing.capture_logs() as quiet_logs:
        explicit = blueprint.bind(
            StubPool(), session_verifier=explicit_verifier, settings=_dev_settings()
        )
        assert explicit.session_verifier is explicit_verifier

        def auth_with_verifier() -> None:
            return None

        auth_with_verifier.session_verifier = explicit_verifier  # type: ignore[attr-defined]  # Why: the documented auth-dependency attribute seam.
        derived_blueprint = compile_admin_router(
            enable_workflows=True, auth_dependency=auth_with_verifier
        )
        derived = derived_blueprint.bind(StubPool(), settings=_dev_settings())
        assert derived.session_verifier is explicit_verifier
    assert not [
        entry
        for entry in quiet_logs
        if entry.get("event")
        in {"admin-sse-no-session-verifier", "progress-stream-no-session-verifier"}
    ]


def test_blueprint_startup_warnings_name_compile_or_bind_remedies(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Warnings emitted on the blueprint path point to compile_admin_router/bind."""
    no_auth_blueprint = compile_admin_router(enable_workflows=True, base_path="/admin")
    no_auth_bundle = no_auth_blueprint.bind(
        StubPool(),
        backend=StubBackend(),
        settings=_dev_settings(TASKQ_REDIS_URL="redis://localhost:6379/0"),
    )
    app = FastAPI()
    setup_admin_state(app, no_auth_bundle)

    def third_party_auth() -> None:
        return None

    auth_blueprint = compile_admin_router(
        enable_workflows=True, auth_dependency=third_party_auth, base_path="/admin"
    )
    auth_blueprint.bind(StubPool(), settings=_dev_settings())

    by_event = {str(entry.get("event")): entry for entry in structlog_capture}
    assert "compile_admin_router" in str(by_event["admin-ui-no-auth"]["detail"])
    assert "compile_admin_router" in str(by_event["progress-router-no-auth"]["detail"])
    assert "bind(" in str(by_event["admin-sse-no-session-verifier"]["detail"])
    assert "bind(" in str(by_event["progress-stream-no-session-verifier"]["detail"])
    assert "bind(" in str(by_event["admin-ui-no-actor-fire-policies"]["remedy"])
    assert "bind(" in str(by_event["admin-ui-no-redis-client"]["remedy"])


# -- Lifecycle, replacement, teardown --


def test_blueprint_mounts_before_and_after_setup_and_in_a_sub_app() -> None:
    """Setup order is flexible, and a sub-app owns the state it serves."""
    blueprint = compile_admin_router(enable_workflows=True, base_path="/admin")
    for setup_first in (True, False):
        bundle = blueprint.bind(
            scripted_progress_pool("taskq", progress_seq=1), settings=_dev_settings()
        )
        app = FastAPI()
        if setup_first:
            setup_admin_state(app, bundle)
            app.include_router(bundle.router, prefix="/admin")
        else:
            app.include_router(bundle.router, prefix="/admin")
            setup_admin_state(app, bundle)
        assert TestClient(app).get("/admin/queues").status_code == 200

    bundle = blueprint.bind(
        scripted_progress_pool("taskq", progress_seq=1), settings=_dev_settings()
    )
    sub_app = FastAPI()
    sub_app.include_router(bundle.router)
    setup_admin_state(sub_app, bundle)
    host = FastAPI()
    host.mount("/admin", sub_app)

    assert TestClient(host).get("/admin/queues").status_code == 200
    assert sub_app.state.taskq_settings is bundle.settings
    assert not hasattr(host.state, "taskq_settings")


def test_replacing_a_bound_bundle_adopts_the_runtime_and_teardown_clears_the_app(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A rebuilt bundle keeps the app's runtime latches; teardown clears all."""
    blueprint = compile_admin_router(enable_workflows=True, base_path="/admin")
    pool = scripted_progress_pool("taskq", progress_seq=1)
    first_bundle = blueprint.bind(
        pool,
        settings=_dev_settings(
            TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS="7.5",
            TASKQ_ADMIN_UI_SECURE_COOKIES="false",
            TASKQ_ADMIN_UI_FRAME_ANCESTORS="self",
        ),
    )
    second_bundle = blueprint.bind(
        pool,
        settings=_dev_settings(
            TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS="1.5",
            TASKQ_ADMIN_UI_SECURE_COOKIES="false",
            TASKQ_ADMIN_UI_FRAME_ANCESTORS="none",
        ),
    )

    app = FastAPI()

    def host_handler(_request: Request, _exc: OSError) -> PlainTextResponse:
        return PlainTextResponse("host", status_code=599)

    app.add_exception_handler(OSError, host_handler)
    setup_admin_state(app, first_bundle)
    app.include_router(first_bundle.router, prefix="/admin")
    client = TestClient(app)
    assert client.get("https://testserver/admin/queues").status_code == 200
    runtime = app.state.taskq_runtime_state
    assert runtime.cookie_scheme_mismatch_warned

    setup_admin_state(app, second_bundle)

    assert app.state.taskq_runtime_state is runtime
    assert app.state.taskq_settings is second_bundle.settings
    assert app.state.taskq_templates is second_bundle.templates
    assert app.state.taskq_templates.globals["poll_interval_ms"] == 1500
    assert app.state.taskq_db_clock_offset is second_bundle.db_clock_offset
    assert app.state.taskq_redis_health_cache is second_bundle.redis_health_cache
    assert app.state.taskq_fleet_snapshot_memo is second_bundle.fleet_snapshot_memo
    assert client.get("https://testserver/admin/queues").status_code == 200
    mismatch_events = [
        event
        for event in structlog_capture
        if event.get("event") == "admin-ui-cookie-scheme-mismatch"
    ]
    assert len(mismatch_events) == 1

    teardown_admin_state(app)
    for attr in _ADMIN_STATE_ATTRS:
        assert not hasattr(app.state, attr), attr
    assert app.exception_handlers[OSError] is host_handler
    teardown_admin_state(app)


def test_teardown_of_one_bound_app_leaves_the_other_healthy() -> None:
    """Teardown is per app even when both share one compiled router."""
    blueprint = compile_admin_router(enable_workflows=True, base_path="/admin")
    bundle_a = blueprint.bind(
        scripted_progress_pool("taskq", progress_seq=1), settings=_dev_settings()
    )
    bundle_b = blueprint.bind(
        scripted_progress_pool("taskq", progress_seq=2), settings=_dev_settings()
    )
    app_a = FastAPI()
    app_b = FastAPI()
    for app, bundle in ((app_a, bundle_a), (app_b, bundle_b)):
        setup_admin_state(app, bundle)
        app.include_router(bundle.router, prefix="/admin")

    assert TestClient(app_a).get("/admin/queues").status_code == 200
    teardown_admin_state(app_a)
    assert not hasattr(app_a.state, "taskq_runtime_state")
    assert TestClient(app_b).get("/admin/queues").status_code == 200
    assert hasattr(app_b.state, "taskq_runtime_state")


def test_bound_app_re_enters_a_second_lifespan_with_a_fresh_runtime() -> None:
    """Teardown removes the runtime so the next lifespan starts fresh."""
    blueprint = compile_admin_router(enable_workflows=True, base_path="/admin")
    bundle = blueprint.bind(settings=_dev_settings())
    app = FastAPI()
    app.include_router(bundle.router, prefix="/admin")

    first_pool = scripted_progress_pool("taskq", progress_seq=1)
    setup_admin_state(app, bundle, pg_pool=first_pool)
    assert TestClient(app).get("/admin/queues").status_code == 200
    first_runtime = app.state.taskq_runtime_state
    teardown_admin_state(app)

    second_pool = scripted_progress_pool("taskq", progress_seq=2)
    setup_admin_state(app, bundle, pg_pool=second_pool)
    assert TestClient(app).get("/admin/queues").status_code == 200
    assert app.state.taskq_pg_pool is second_pool
    assert app.state.taskq_runtime_state is not first_runtime


def test_blueprint_setup_refuses_a_bound_surface_change_under_a_mounted_router() -> None:
    """A rebuilt blueprint cannot switch workflows beneath a mounted router."""
    enabled = compile_admin_router(enable_workflows=True, base_path="/admin")
    disabled = compile_admin_router(enable_workflows=False, base_path="/admin")
    enabled_bundle = enabled.bind(StubPool(), settings=_dev_settings())
    disabled_bundle = disabled.bind(StubPool(), settings=_dev_settings())

    app = FastAPI()
    setup_admin_state(app, enabled_bundle)
    app.include_router(enabled_bundle.router, prefix="/admin")

    with pytest.raises(ValueError, match=r"enable_workflows.*already-mounted router"):
        setup_admin_state(app, disabled_bundle)


# -- Fail-closed posture before setup --


def test_mounted_blueprint_before_setup_serves_static_and_bare_prefix_framed_and_cookie_free() -> (
    None
):
    """Unsetup static and bare-prefix routes stay framed, cookie-free, and
    free of auth, host dependencies, and pool checkouts."""
    auth_calls: list[str] = []
    host_calls: list[str] = []

    def deny_auth() -> None:
        auth_calls.append("auth")
        raise HTTPException(status_code=401, detail="Unauthorized")

    async def host_guard() -> None:
        host_calls.append("host")

    pool = CheckoutRecordingPool()
    blueprint = compile_admin_router(
        enable_workflows=True,
        auth_dependency=deny_auth,
        dependencies=[Depends(host_guard)],
        base_path="/admin",
        redirect_bare_prefix=True,
    )
    bundle = blueprint.bind(pool, settings=_dev_settings())
    app = FastAPI()
    app.include_router(bundle.router, prefix="/admin")
    client = TestClient(app, follow_redirects=False)

    asset = client.get("/admin/static/admin.css")
    assert asset.status_code == 200
    assert asset.headers["x-frame-options"] == "DENY"
    assert asset.headers.get_list("content-security-policy") == ["frame-ancestors 'none'"]
    assert "taskq_csrf_token" not in _cookie_names(asset)
    assert client.head("/admin/static/admin.css").status_code == 200
    validator = {"If-None-Match": asset.headers["etag"]}
    assert client.get("/admin/static/admin.css", headers=validator).status_code == 304
    assert client.head("/admin/static/admin.css", headers=validator).status_code == 304
    missing = client.get("/admin/static/no-such-asset.css")
    assert missing.status_code == 404
    assert missing.headers["x-frame-options"] == "DENY"
    assert missing.headers.get_list("content-security-policy") == ["frame-ancestors 'none'"]

    bare = client.get("/admin")
    assert bare.status_code == 307
    assert bare.headers["location"] == "/admin/"
    assert bare.headers["x-frame-options"] == "DENY"
    bad = client.get("/admin?x=%0d")
    assert bad.status_code == 400
    assert bad.headers["x-frame-options"] == "DENY"

    assert auth_calls == []
    assert host_calls == []
    assert pool.checkouts == 0

    denied = client.get("/admin/queues")
    assert denied.status_code == 401
    assert denied.headers["x-frame-options"] == "DENY"
    assert denied.headers.get_list("content-security-policy") == ["frame-ancestors 'none'"]
    assert "taskq_csrf_token" not in _cookie_names(denied)
    assert auth_calls == ["auth"]
    assert host_calls == []
    assert pool.checkouts == 0


def test_mounted_blueprint_allowed_auth_before_setup_delegates_pool_unavailability() -> None:
    """Allowed auth before setup raises AdminPoolUnavailableError to the host."""
    pool = CheckoutRecordingPool()
    blueprint = compile_admin_router(
        enable_workflows=True,
        auth_dependency=_allow_everyone,
        base_path="/admin",
    )
    bundle = blueprint.bind(pool, settings=_dev_settings())
    app = FastAPI()
    host_calls: list[str] = []

    def host_handler(_request: Request, exc: AdminPoolUnavailableError) -> PlainTextResponse:
        host_calls.append(type(exc).__name__)
        return PlainTextResponse("host-pool-unavailable", status_code=503)

    app.add_exception_handler(AdminPoolUnavailableError, host_handler)
    app.include_router(bundle.router, prefix="/admin")

    response = TestClient(app, raise_server_exceptions=False).get(
        "/admin/queues", headers={"Accept": "text/html"}
    )

    assert response.status_code == 503
    assert response.text == "host-pool-unavailable"
    assert host_calls == ["AdminPoolUnavailableError"]
    assert pool.checkouts == 0
    assert "taskq_csrf_token" not in _cookie_names(response)
