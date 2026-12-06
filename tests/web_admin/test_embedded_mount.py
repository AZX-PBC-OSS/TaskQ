"""Behavioural tests for embedding the TaskQ admin router in a host FastAPI app.

Covers:
- Host ``app.state`` isolation (no clobber of ``app.state.settings`` or other host keys)
- Backwards-compatible fallback for manual legacy ``app.state`` wiring
- OpenAPI schema hygiene (``include_in_schema=False`` default across admin, progress, and SSO)
- Opt-in bare-prefix redirect (``redirect_bare_prefix=True``) ahead of an SPA catch-all
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Annotated, Any

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from fastapi import Depends, FastAPI, Request
from fastapi.responses import HTMLResponse
from fastapi.testclient import TestClient

from taskq.settings import TaskQSettings
from taskq.web.admin import (
    create_router,
    get_base_path,
    get_pg_pool,
    get_redis_client,
    get_schema,
    get_settings,
    get_templates,
    setup_admin_state,
)
from taskq.web.progress import create_router as create_progress_router

from . import _StubPool

pytestmark = [pytest.mark.fastapi]


@dataclass
class _HostSettings:
    app_name: str = "my-host-service"
    admin_actions_enabled: bool = True


# ── Host app.state isolation ─────────────────────────────────────────────


def test_setup_admin_state_preserves_host_settings_and_other_state(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
) -> None:
    """setup_admin_state stores TaskQ state under taskq_* names so host
    app.state.settings and sibling host keys are never clobbered."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "false")

    host_settings = _HostSettings(app_name="billing-api", admin_actions_enabled=True)
    host_templates = object()
    host_backend = object()

    app = FastAPI()
    app.state.settings = host_settings
    app.state.templates = host_templates
    app.state.backend = host_backend

    @app.get("/api/host-info")
    async def host_info(request: Request) -> dict[str, str]:
        return {"app_name": request.app.state.settings.app_name}

    bundle = create_router(stub_pool, base_path="/taskq")  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/taskq")

    # Host state untouched by setup_admin_state.
    assert app.state.settings is host_settings
    assert app.state.templates is host_templates
    assert app.state.backend is host_backend
    assert app.state.taskq_settings is bundle.settings

    client = TestClient(app)
    host_resp = client.get("/api/host-info")
    assert host_resp.status_code == 200
    assert host_resp.json() == {"app_name": "billing-api"}

    # TaskQ admin endpoints read TaskQ's settings (admin_actions_enabled=False),
    # not the host's settings (admin_actions_enabled=True).
    refused = client.post("/taskq/queues/default/pause")
    assert refused.status_code == 403
    assert "TASKQ_ADMIN_ACTIONS_ENABLED=false" in refused.json()["detail"]


def test_host_setting_app_state_after_setup_admin_state_does_not_affect_taskq(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
) -> None:
    """Host writing app.state.settings AFTER setup_admin_state does not override
    TaskQ's namespaced taskq_settings."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "false")

    app = FastAPI()
    bundle = create_router(stub_pool, base_path="/taskq")  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/taskq")

    # Host writes its own settings afterwards.
    app.state.settings = _HostSettings(app_name="post-setup", admin_actions_enabled=True)

    client = TestClient(app)
    refused = client.post("/taskq/queues/default/pause")
    assert refused.status_code == 403
    assert "TASKQ_ADMIN_ACTIONS_ENABLED=false" in refused.json()["detail"]
    assert app.state.settings.app_name == "post-setup"


def test_legacy_manual_app_state_fallback_when_taskq_keys_absent(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
) -> None:
    """Callers that manually populate legacy app.state.settings = TaskQSettings(...)
    without calling setup_admin_state keep working seamlessly."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool, base_path="/legacy")  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.

    app = FastAPI()
    app.state.pg_pool = bundle.pg_pool
    app.state.schema = bundle.schema
    app.state.redis_client = bundle.redis_client
    app.state.templates = bundle.templates
    app.state.settings = bundle.settings
    app.state.base_path = bundle.base_path

    @app.get("/state-check")
    async def state_check(
        settings: Annotated[TaskQSettings, Depends(get_settings)],
        pool: Annotated[Any, Depends(get_pg_pool)],
        schema: Annotated[str, Depends(get_schema)],
        redis_client: Annotated[Any, Depends(get_redis_client)],
        templates: Annotated[Any, Depends(get_templates)],
        base_path: Annotated[str, Depends(get_base_path)],
    ) -> dict[str, object]:
        return {
            "same_settings": settings is bundle.settings,
            "same_pool": pool is bundle.pg_pool,
            "schema": schema,
            "redis_is_none": redis_client is None,
            "same_templates": templates is bundle.templates,
            "base_path": base_path,
        }

    client = TestClient(app)
    resp = client.get("/state-check")
    assert resp.status_code == 200
    assert resp.json() == {
        "same_settings": True,
        "same_pool": True,
        "schema": "taskq",
        "redis_is_none": True,
        "same_templates": True,
        "base_path": "/legacy",
    }


def test_get_settings_refuses_foreign_host_settings_when_taskq_settings_absent() -> None:
    """If setup_admin_state was never called and app.state.settings holds a
    non-TaskQ object, get_settings must not misread it as TaskQSettings."""
    app = FastAPI()
    app.state.settings = _HostSettings()

    @app.get("/state-check")
    async def state_check(
        settings: Annotated[TaskQSettings, Depends(get_settings)],
    ) -> dict[str, object]:
        return {"env": settings.environment}

    client = TestClient(app, raise_server_exceptions=True)
    with pytest.raises(AttributeError, match="taskq_settings"):
        client.get("/state-check")


# ── OpenAPI schema hygiene ───────────────────────────────────────────────


def test_embedded_admin_routes_excluded_from_host_openapi_by_default(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
) -> None:
    """Mounting the admin router with defaults must not pollute the host app's
    /openapi.json with HTML, fragment, SSE, static, or nested progress routes."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    app = FastAPI()

    @app.get("/api/widgets")
    async def list_widgets() -> dict[str, list[str]]:
        return {"widgets": []}

    bundle = create_router(stub_pool, base_path="/taskq")  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/taskq")

    client = TestClient(app)
    schema = client.get("/openapi.json").json()
    paths = set(schema["paths"].keys())
    assert paths == {"/api/widgets"}


def test_admin_router_include_in_schema_opt_in(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
) -> None:
    """Passing include_in_schema=True opts admin routes into /openapi.json."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    app = FastAPI()
    bundle = create_router(stub_pool, base_path="/taskq", include_in_schema=True)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/taskq")

    client = TestClient(app)
    paths = set(client.get("/openapi.json").json()["paths"].keys())
    assert "/taskq/queues" in paths
    assert "/taskq/sse/{topic}" in paths
    assert "/taskq/jobs/api/job/{job_id}/progress/stream" in paths


def test_standalone_progress_router_excluded_from_openapi_by_default(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
) -> None:
    """Standalone progress router defaults to include_in_schema=False and supports opt-in."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    app_default = FastAPI()
    app_default.include_router(
        create_progress_router(stub_pool, None),  # pyright: ignore[reportArgumentType]
        prefix="/jobs",
    )
    assert TestClient(app_default).get("/openapi.json").json()["paths"] == {}

    app_opt_in = FastAPI()
    app_opt_in.include_router(
        create_progress_router(stub_pool, None, include_in_schema=True),  # pyright: ignore[reportArgumentType]
        prefix="/jobs",
    )
    opt_in_paths = set(TestClient(app_opt_in).get("/openapi.json").json()["paths"].keys())
    assert "/jobs/api/job/{job_id}/progress/stream" in opt_in_paths
    assert "/jobs/api/job/{job_id}/state" in opt_in_paths


# ── Opt-in bare-prefix redirect ahead of SPA catch-all ───────────────────


def test_bare_prefix_redirect_beats_spa_catchall_and_preserves_query(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
) -> None:
    """With redirect_bare_prefix=True, GET/HEAD /taskq redirects to /taskq/
    (preserving query strings) instead of falling through to a host SPA catch-all."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    app = FastAPI()

    bundle = create_router(
        stub_pool,  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        base_path="/taskq",
        redirect_bare_prefix=True,
    )
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/taskq")

    @app.get("/{full_path:path}")
    async def spa_catchall(full_path: str) -> HTMLResponse:
        return HTMLResponse(content=f"spa:{full_path}", status_code=404)

    client = TestClient(app)

    # Bare prefix hits TaskQ's redirect, NOT the SPA catch-all.
    bare = client.get("/taskq", follow_redirects=False)
    assert bare.status_code == 307
    assert bare.headers["location"] == "/taskq/"

    # Query string is preserved on a strictly relative same-origin redirect target.
    with_query = client.get("/taskq?tab=archived&next=//evil.example", follow_redirects=False)
    assert with_query.status_code == 307
    assert with_query.headers["location"] == "/taskq/?tab=archived&next=//evil.example"

    # HEAD is also handled without 405.
    head = client.head("/taskq", follow_redirects=False)
    assert head.status_code == 307
    assert head.headers["location"] == "/taskq/"

    # Following the redirect chain reaches /taskq/queues.
    trailing = client.get("/taskq/", follow_redirects=False)
    assert trailing.status_code == 302
    assert trailing.headers["location"] == "queues"

    # Unrelated host routes still reach the SPA catch-all.
    spa = client.get("/dashboard/overview")
    assert spa.status_code == 404
    assert spa.text == "spa:dashboard/overview"

    # Bare-prefix redirect stays excluded from OpenAPI by default.
    assert "/taskq" not in client.get("/openapi.json").json()["paths"]


def test_bare_prefix_redirect_with_root_mount_does_not_break(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
) -> None:
    """Root mounts (base_path='') ignore redirect_bare_prefix so include_router
    never hits FastAPI's empty-prefix-and-path error."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    app = FastAPI()
    bundle = create_router(stub_pool, base_path="", redirect_bare_prefix=True)  # pyright: ignore[reportArgumentType]
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)

    client = TestClient(app)
    resp = client.get("/", follow_redirects=False)
    assert resp.status_code == 302
    assert resp.headers["location"] == "queues"


@pytest.mark.parametrize(
    "bad_prefix",
    [
        "//evil.com",
        "///evil.com",
        "https://evil.com",
        "http://evil.com/taskq",
        "/\\evil.com",
        "/taskq/",
        "/",
        "taskq",
        "/taskq?foo=bar",
        "/taskq#frag",
        "/taskq\r\nX-Injected: 1",
        "   ",
    ],
)
def test_bare_prefix_redirect_rejects_unsafe_base_paths(
    bad_prefix: str,
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
) -> None:
    """Open-redirect, header-injection, and malformed prefixes fail closed at create_router."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    with pytest.raises(ValueError, match="invalid base_path for redirect_bare_prefix"):
        create_router(stub_pool, base_path=bad_prefix, redirect_bare_prefix=True)  # pyright: ignore[reportArgumentType]
