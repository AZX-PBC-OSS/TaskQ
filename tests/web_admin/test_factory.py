"""Tests for taskq.web.admin: create_router factory function and related invariants."""

from collections.abc import Callable
from datetime import timedelta
from typing import Any, cast

import pytest
import structlog.testing

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from fastapi import FastAPI
from fastapi.testclient import TestClient

import taskq.web.admin._factory as _factory_mod
import taskq.web.admin._pool_backend as _pool_backend_mod
import taskq.web.admin._static as _static_mod
import taskq.web.admin.dead_letters as _dead_letters_mod
import taskq.web.admin.jobs as _jobs_mod
import taskq.web.admin.ops as _ops_mod
import taskq.web.admin.queues as _queues_mod
import taskq.web.admin.sse as _sse_mod
import taskq.web.admin.workers as _workers_mod
from taskq.web.admin import (
    ActorFirePolicy,
    ActorFirePolicyLike,
    AdminBundle,
    create_router,
    project_actor_fire_policy,
    setup_admin_state,
)
from tests._import_discipline import couples_to_at_import_time, has_future_annotations

from . import StubBackend, _StubPool

#: Every module in the admin package, checked as one set so a new module is
#: covered by adding it here rather than by remembering to write two tests.
pytestmark = [pytest.mark.fastapi]
_ADMIN_MODULES = (
    _factory_mod,
    _dead_letters_mod,
    _pool_backend_mod,
    _static_mod,
    _jobs_mod,
    _ops_mod,
    _queues_mod,
    _sse_mod,
    _workers_mod,
)

# ── create_router returns APIRouter ────────────────────────────────────


def test_create_router_returns_api_router(stub_pool: _StubPool) -> None:
    """create_router returns an AdminBundle whose .router is a FastAPI APIRouter with a GET / route."""
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    assert hasattr(bundle.router, "routes")
    route_paths = [getattr(r, "path", None) for r in bundle.router.routes]  # pyright: ignore[reportUnknownVariableType]  # Why: APIRouter.routes is not fully typed; test inspects route shape.
    assert "/" in route_paths


# ── Schema validation ──────────────────────────────────────────────────


def test_invalid_schema_raises_value_error(stub_pool: _StubPool) -> None:
    """Schema parameter validated against _IDENT_RE; rejects SQL-unsafe names."""
    with pytest.raises(ValueError, match="invalid schema identifier"):
        create_router(stub_pool, schema="; DROP TABLE jobs--")  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.


# ── : GET / redirects to /queues with 302 ─────────────────────────


def test_root_redirects_to_queues(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """GET / returns 302 redirect to queues (relative URL for prefix-safe routing)."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/", follow_redirects=False)  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 302  # pyright: ignore[reportUnknownVariableType]
    assert response.headers.get("location", "") == "queues"  # pyright: ignore[reportUnknownVariableType]


def test_root_redirect_is_prefix_safe(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """Regression: relative redirect resolves correctly when router is mounted at a prefix.

    The standard deployment mounts the router at /admin. An absolute
    /queues redirect would send the browser to /queues (404), not /admin/queues.
    A relative ``queues`` redirect resolves against the current path.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    client = TestClient(app)
    response = client.get("/admin/", follow_redirects=False)  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 302  # pyright: ignore[reportUnknownVariableType]
    location = response.headers.get("location", "")  # pyright: ignore[reportUnknownVariableType]
    assert location == "queues"  # pyright: ignore[reportUnknownVariableType]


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


def test_auth_dependency_applied_to_all_routes(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """When auth_dependency is provided, routes return 401 when it denies."""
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
    assert response.status_code == 302  # pyright: ignore[reportUnknownVariableType]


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


# ── No import from taskq.worker ──────────────────────────────────────


def test_no_worker_import() -> None:
    """The admin package must not couple to ``taskq.worker`` at import time.

    Every admin module is checked for module-level coupling. The run-now
    request's separate runtime guard forbids handler-local worker imports too,
    including imports hidden by an already-populated module cache.
    """
    offenders = {
        mod.__name__: hits
        for mod in _ADMIN_MODULES
        if (hits := couples_to_at_import_time(mod, "taskq.worker"))
    }
    assert not offenders, (
        "admin modules importing taskq.worker at module level:\n"
        + "\n".join(f"  - {m}: {', '.join(h)}" for m, h in offenders.items())
        + "\n\nMove shared implementation into a neutral module instead; "
        "handler-local worker imports are forbidden too."
    )


# ── No from __future__ import annotations ──────────────────────────────


def test_no_future_annotations() -> None:
    """FastAPI resolves handler annotations at runtime; PEP 563 stringifies
    them and breaks dependency injection. Parsed rather than grepped so a
    mention in a comment or docstring cannot trip it."""
    offenders = sorted(mod.__name__ for mod in _ADMIN_MODULES if has_future_annotations(mod))
    assert not offenders, (
        "admin modules using `from __future__ import annotations`, which "
        "stringifies the annotations FastAPI needs at runtime:\n"
        + "\n".join(f"  - {m}" for m in offenders)
    )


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


# ── Auto-discovery mechanism ───────────────────────────────────────────


def test_static_route_registered_via_discovery(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """The static route is registered via _static.register, not hardcoded in _factory."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    route_paths = [getattr(r, "path", None) for r in bundle.router.routes]  # pyright: ignore[reportUnknownVariableType]  # Why: APIRouter.routes is not fully typed.
    assert "/static/{path:path}" in route_paths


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

    past = datetime(2020, 1, 1)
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


# ── the router-level cache dependency ──────────────────────────────


def _clock_offset_probe_app(stub_pool: _StubPool, offset: Any) -> Any:
    """A minimal app whose /probe route carries the real router-level cache
    dependency exactly as ``create_router`` installs it, so the method gate is
    tested through the request path."""
    from fastapi import APIRouter, Depends, FastAPI

    from taskq.settings import TaskQSettings

    app = FastAPI()
    app.state.pg_pool = stub_pool
    app.state.settings = TaskQSettings()
    caches = _factory_mod._app_caches_dependency(  # pyright: ignore[reportPrivateUsage]  # Why: the dependency factory is the seam the router installs.
        offset,
        _factory_mod._RedisHealthCache(),  # pyright: ignore[reportPrivateUsage]  # Why: as above.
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


# ── : SSE session re-check derivation (#316) ──────────────────────────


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
    the code-declared defaults: a structured startup warning names the gap
    and the projection remedy once per router, never per request. Two
    routers must not suppress each other's disclosure."""
    first = create_router(stub_pool, backend=StubBackend())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    second = create_router(stub_pool, backend=StubBackend())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.

    warnings = [e for e in structlog_capture if e.get("event") == "admin-ui-no-actor-fire-policies"]
    assert len(warnings) == 2, (
        "each backend-enabled router must disclose its own missing mapping; "
        f"got {len(warnings)} warnings ({[e.get('event') for e in structlog_capture]})"
    )
    assert all("project_actor_fire_policy" in str(e.get("remedy", "")) for e in warnings)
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
