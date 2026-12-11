"""Behavioural tests for embedding the TaskQ admin router in a host FastAPI app.

Covers:
- Host ``app.state`` isolation (no clobber of ``app.state.settings`` or other host keys)
- Host exception-handler delegation outside the admin mount
- The admin's error surfaces: HTTP pass-through, and the chrome a refusal carries
  before and after authentication completed
- Embedded-host auth rerouting: a pre-auth ``401`` hand-off to the host's login
  route (or its ``HX-Redirect``), the ``403``/home escape hatch, and the
  return-to path the mount derives from the request itself
- The assembled journey: one host booted through the real production entry
  points, walking one browser from the anonymous login hand-off through the
  refusal page's static assets, the signed-in operator's shared strict-CSP
  combobox, and a mid-session expiry on a live poll, plus the built-in SSO
  allowlist refusal mounted for real and the shutdown half of the wiring
- Backwards-compatible fallback for manual legacy ``app.state`` wiring
- OpenAPI schema hygiene (``include_in_schema=False`` default across admin, progress, and SSO)
- Opt-in bare-prefix redirect (``redirect_bare_prefix=True``) ahead of an SPA catch-all
"""

from __future__ import annotations

import asyncio
import json
import re
import time
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
from html import escape
from typing import Annotated, Any
from urllib.parse import parse_qs, urlsplit

import asyncpg
import httpx
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

import structlog.types
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
from fastapi.testclient import TestClient
from jinja2 import DictLoader, Environment
from starlette.datastructures import State
from starlette.exceptions import HTTPException as StarletteHTTPException

from taskq import TaskQ
from taskq._fire_policy import ActorFirePolicy
from taskq._ids import new_job_id, new_uuid
from taskq.backend.postgres import PostgresMutationView
from taskq.dlq import DeadLetterEntry
from taskq.settings import TaskQSettings
from taskq.web._sse_limit import acquire_pool_listen_slot
from taskq.web.admin import (
    AdminBundle,
    create_router,
    get_base_path,
    get_csrf_token,
    get_pg_pool,
    get_redis_client,
    get_schema,
    get_settings,
    get_stream_pool,
    get_templates,
    setup_admin_state,
    teardown_admin_state,
    validate_csrf,
)
from taskq.web.admin._auth_redirect import AuthRedirects
from taskq.web.admin._factory import (  # pyright: ignore[reportPrivateUsage]  # Why: this module owns the legacy app.state dependency fallback contract and the backend dependency.
    get_actor_fire_policies,
    get_backend,
)
from taskq.web.admin._state import (  # pyright: ignore[reportPrivateUsage]  # Why: the live-resolution leaf is the contract these tests pin; it is not a public surface.
    _ADMIN_STATE_ATTRS,
    AdminPoolUnavailableError,
    resolve_live_backend,
)
from taskq.web.admin.auth import (  # pyright: ignore[reportPrivateUsage]  # Why: a real auth dependency arms this per-request logout token, so a test dependency arms it the same way to keep the sign-out assertions non-vacuous.
    _session as _sso_session,
)
from taskq.web.progress import create_router as create_progress_router

from . import ServedPage, StubAcquireContext, StubBackend, _StubPool
from ._fixtures import (
    UnreachablePgPool,
    legacy_wired_admin_app,
    live_lifespan,
)
from .test_security_headers import _AppendHostCsp, _CspResponseAudit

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


def test_setup_admin_state_warns_once_naming_shadowed_legacy_taskq_keys(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A host upgraded from the old manual wiring carries TaskQ-typed values
    on the un-namespaced keys; ``setup_admin_state`` shadows them with its
    ``taskq_*`` keys and must say so once, naming the keys — the admin reads
    only the ``taskq_*`` names, so writes to the legacy keys silently stop
    mattering from that call on."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    import time

    from taskq.ratelimit.registry import RateLimitRegistry
    from taskq.testing import InMemoryBackend

    class _MonotonicClock:
        def monotonic(self) -> float:
            return time.monotonic()

        def time(self) -> float:
            return time.time()

    app = FastAPI()
    app.state.settings = TaskQSettings.load()
    app.state.backend = InMemoryBackend(clock=_MonotonicClock())
    app.state.rate_limit_registry = RateLimitRegistry()
    app.state.actor_fire_policies = {"billing": object()}
    app.state.workflow_app = object()

    bundle = create_router(stub_pool, base_path="/taskq")  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    setup_admin_state(app, bundle)

    shadowed = [e for e in structlog_capture if e["event"] == "admin-state-legacy-keys-shadowed"]
    assert len(shadowed) == 1, (
        f"exactly one shadowing warning expected, saw {len(shadowed)}: "
        f"{[e.get('keys') for e in shadowed]}"
    )
    assert set(shadowed[0]["keys"]) == {
        "settings",
        "backend",
        "rate_limit_registry",
        "actor_fire_policies",
        "workflow_app",
    }


def test_setup_admin_state_does_not_warn_for_foreign_host_state(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A host's own settings object, pool, and templates on the legacy key
    names are foreign state the admin never reads: no shadowing warning,
    ever — the warning is for TaskQ-typed values only."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    app = FastAPI()
    app.state.settings = _HostSettings()
    app.state.pg_pool = object()  # the host's own pool handle (examples/app.py's shape)
    app.state.templates = object()
    app.state.backend = object()

    bundle = create_router(stub_pool, base_path="/taskq")  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    setup_admin_state(app, bundle)

    assert not [e for e in structlog_capture if e["event"] == "admin-state-legacy-keys-shadowed"]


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
    policies = {"billing": ActorFirePolicy(priority=3)}
    app.state.actor_fire_policies = policies

    @app.get("/state-check")
    async def state_check(
        settings: Annotated[TaskQSettings, Depends(get_settings)],
        pool: Annotated[Any, Depends(get_pg_pool)],
        schema: Annotated[str, Depends(get_schema)],
        redis_client: Annotated[Any, Depends(get_redis_client)],
        templates: Annotated[Any, Depends(get_templates)],
        base_path: Annotated[str, Depends(get_base_path)],
        fire_policies: Annotated[object, Depends(get_actor_fire_policies)],
    ) -> dict[str, object]:
        return {
            "same_settings": settings is bundle.settings,
            "same_pool": pool is bundle.pg_pool,
            "schema": schema,
            "redis_is_none": redis_client is None,
            "same_templates": templates is bundle.templates,
            "base_path": base_path,
            "same_actor_fire_policies": fire_policies is policies,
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
        "same_actor_fire_policies": True,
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


# ── Per-app caches under manual legacy wiring ────────────────────────────
#
# A host that predates ``setup_admin_state`` populates the legacy keys by
# hand. Its admin pages must still render from, and keep fresh, the cache
# objects its own bundle built, and two such hosts in one process must not
# share a measured offset or a Redis verdict. The DLQ bulk POSTs, the other
# age-rendering path, are covered where those routes live
# (tests/web_admin/test_dead_letters.py).


def _dead_letter_entry(entered_at: datetime) -> DeadLetterEntry:
    """One open dead-letter entry whose age the list page renders."""
    return DeadLetterEntry(
        dead_letter_id=new_uuid(),
        source_job_id=new_job_id(),
        source_attempt=1,
        source_finished_at=entered_at,
        actor="send_email",
        queue="default",
        error_class="ValueError",
        original_status="failed",
        dlq_reason="retries_exhausted",
        owner_kind="vanilla",
        flow_id=None,
        step_key=None,
        has_batch_id=False,
        entered_at=entered_at,
        state="open",
    )


def _ledger_entries_backend(entered_at: datetime) -> StubBackend:
    """A backend whose one open dead letter entered at *entered_at*."""
    return StubBackend(dead_letter_entries=[_dead_letter_entry(entered_at)])


class _RedisProbe:
    """Redis-client double whose verdict (and lifecycle calls) the test owns.

    Speaks the two lifecycle calls a TaskQ client makes on a caller-supplied
    or URL-opened handle: nothing for a probe-only use, ``initialize()`` at
    open and ``aclose()`` at teardown.
    """

    def __init__(self, *, reachable: bool) -> None:
        self._reachable = reachable
        self.ping_calls = 0
        self.aclose_calls = 0

    async def ping(self) -> bool:
        self.ping_calls += 1
        if not self._reachable:
            raise ConnectionError("redis unreachable")
        return True

    async def initialize(self) -> _RedisProbe:
        """The eager first round trip ``JobsClient._open_redis()`` performs."""
        return self

    async def aclose(self) -> None:
        """Teardown hook ``close_redis_bounded`` calls."""
        self.aclose_calls += 1


async def _read(client: httpx.AsyncClient, url: str) -> str:
    """GET *url* and return its HTML, failing loudly on a non-200."""
    resp = await client.get(url)
    assert resp.status_code == 200, f"{url}: {resp.status_code} {resp.text[:200]}"
    return resp.text


async def test_legacy_manual_wiring_refreshes_the_offset_its_filter_renders(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without ``setup_admin_state``, a read page still re-measures the very
    offset its ``time_ago`` filter renders with.

    The app clock runs five minutes ahead of the database clock (ntp drift,
    a paused vm), so the page renders a just-entered dead letter as seconds
    old only if the probe wrote the offset the filter then reads - a probe
    that measured a second, disconnected instance leaves the filter at zero
    and inflates the age by the whole skew.
    """
    import taskq.web.admin._factory as factory
    from tests._clock_skew import app_clock_ahead

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setattr(factory, "_app_now", app_clock_ahead(timedelta(minutes=5)))
    entered_at = datetime.now(UTC) - timedelta(seconds=5)
    app, bundle = legacy_wired_admin_app(
        _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        schema="taskq",
        base_path="/legacy",
        backend=_ledger_entries_backend(entered_at),
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        html = await _read(client, "/legacy/dead-letters")

    assert "5 minutes ago" not in html, (
        "the page aged the row against the app clock: the probe measured an "
        "offset the filter never reads"
    )
    assert re.search(r">(?:now|a second ago|\d+ seconds ago)</td>", html) is not None, (
        "expected the just-entered dead letter's age to be seconds old"
    )
    assert bundle.db_clock_offset.seconds < -200.0, (
        "the probe must write the offset the filter renders with"
    )
    assert not hasattr(app.state, "taskq_db_clock_offset"), (
        "the manual wiring never writes the TaskQ-namespaced keys"
    )


async def test_legacy_manual_wiring_keeps_each_app_redis_verdict(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two hand-wired hosts in one process keep their own Redis verdict for
    HTML renders and ``/sse/mode``, each probing at most once per TTL."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    healthy = _RedisProbe(reachable=True)
    broken = _RedisProbe(reachable=False)
    app_a, _bundle_a = legacy_wired_admin_app(
        _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        schema="taskq",
        base_path="/admin",
        redis_client=healthy,
    )
    app_b, _bundle_b = legacy_wired_admin_app(
        _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: as above.
        schema="taskq",
        base_path="/admin",
        redis_client=broken,
    )

    async with (
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app_a), base_url="http://a") as a,
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app_b), base_url="http://b") as b,
    ):
        assert 'data-mode="realtime"' in await _read(a, "/admin/queues")
        assert 'data-mode="polling-degraded"' in await _read(b, "/admin/queues")
        assert (await a.get("/admin/sse/mode")).json() == {"realtime": True}
        assert (await b.get("/admin/sse/mode")).json() == {"realtime": False}

    assert (healthy.ping_calls, broken.ping_calls) == (1, 1), (
        "each app caches its own verdict: one probe per app per TTL, and no "
        "app's failing client decides the other's mode"
    )


# ── Deferred and TaskQ-client wiring ────────────────────────────────────
#
# A host may build the admin router before its lifespan opens anything and
# bind the live resources at setup_admin_state, or hand the router a TaskQ
# client whose pool, backend, and Redis client rotate underneath it. These
# tests drive the served pages, so resolution is proven where it is used, and
# a closed client must fail closed exactly like a dead database.


def _request_for(app: FastAPI) -> Request:
    """A request bound to *app*, so a dependency resolves the app's own state."""
    return Request(scope={"type": "http", "app": app})


def _deferred_bundle(**router_kwargs: Any) -> AdminBundle:
    """The router a host builds before its lifespan opens anything."""
    return create_router(base_path="/admin", **router_kwargs)


def test_deferred_raw_wiring_binds_the_live_resources_at_readiness(
    stub_pool: _StubPool,
) -> None:
    """``create_router()`` with no pool succeeds before the lifespan; the
    pool, backend, and Redis client are bound in ``setup_admin_state`` and the
    pages read through them."""
    app = FastAPI()
    bundle = _deferred_bundle()
    assert bundle.pg_pool is None, "construction must not invent a pool"

    setup_admin_state(app, bundle, pg_pool=stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    app.include_router(bundle.router, prefix="/admin")

    assert app.state.taskq_client is None
    assert app.state.taskq_pg_pool is stub_pool
    assert app.state.taskq_stream_pool is None
    assert app.state.taskq_backend is None
    assert app.state.taskq_redis_client is None
    response = TestClient(app).get("/admin/queues")
    assert response.status_code == 200, response.text[:200]


def test_setup_publishes_a_dedicated_stream_pool_and_normalizes_the_primary(
    stub_pool: _StubPool,
) -> None:
    """A dedicated ``stream_pool`` reaches ``app.state.taskq_stream_pool`` (the
    LISTEN consumers' normalized input); passing the live primary pool itself
    is shared mode and publishes ``None``. The bundle is a construction-time
    input and is never rewritten by readiness."""
    dedicated = _StubPool()
    app = FastAPI()
    bundle = _deferred_bundle()

    setup_admin_state(app, bundle, pg_pool=stub_pool, stream_pool=dedicated)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pools.
    assert app.state.taskq_stream_pool is dedicated
    assert bundle.stream_pool is None, "readiness must not write bindings back onto the bundle"

    shared_app = FastAPI()
    shared_bundle = _deferred_bundle()
    setup_admin_state(shared_app, shared_bundle, pg_pool=stub_pool, stream_pool=stub_pool)  # pyright: ignore[reportArgumentType]  # same object: shared mode
    assert shared_app.state.taskq_stream_pool is None
    assert shared_bundle.stream_pool is None


def test_repeated_setup_retains_the_bound_stream_pool_and_refuses_a_different_one(
    stub_pool: _StubPool,
) -> None:
    """The stream pool is a persisted binding like the primary pool: a repeated
    no-argument setup keeps serving it, and rebinding the bundle to a different
    one is refused (the LISTEN streams would be split between two pools)."""
    dedicated = _StubPool()
    app = FastAPI()
    bundle = _deferred_bundle()

    setup_admin_state(app, bundle, pg_pool=stub_pool, stream_pool=dedicated)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    setup_admin_state(app, bundle)
    assert app.state.taskq_stream_pool is dedicated

    with pytest.raises(ValueError, match="already bound to a stream pool"):
        setup_admin_state(app, bundle, stream_pool=_StubPool())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.


def test_repeated_setup_retains_the_bound_resources(stub_pool: _StubPool) -> None:
    """A second ``setup_admin_state(app, bundle)`` with no arguments keeps
    serving every resource binding the first call published on ``app.state``."""
    app = FastAPI()
    bundle = _deferred_bundle()
    backend = StubBackend()
    redis_client = object()
    setup_admin_state(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        app,
        bundle,
        pg_pool=stub_pool,
        backend=backend,
        redis_client=redis_client,
    )
    setup_admin_state(app, bundle)

    assert app.state.taskq_pg_pool is stub_pool
    assert app.state.taskq_backend is backend
    assert app.state.taskq_redis_client is redis_client
    # The per-lifespan bindings live on app.state only: a deferred bundle that
    # accumulated them could not be set up again by the app's next lifespan.
    assert bundle.pg_pool is None
    assert bundle.backend is None
    assert bundle.redis_client is None


async def test_repeated_setup_preserves_live_swapped_resources_on_app_state() -> None:
    """A host that rotates ``app.state.taskq_pg_pool`` (or swaps
    ``taskq_stream_pool``, ``taskq_redis_client``, or ``taskq_backend``) and
    later re-runs ``setup_admin_state(app, bundle)`` keeps serving the live
    replacement handles rather than resolving them from construction-time
    bundle fields."""
    retired_pool = _ClosableStubPool(progress_seq=1)
    rotated_pool = _ClosableStubPool(progress_seq=2)
    initial_stream = _StubPool()
    rotated_stream = _StubPool()
    initial_backend = StubBackend()
    rotated_backend = StubBackend()
    initial_redis = _RedisProbe(reachable=False)
    rotated_redis = _RedisProbe(reachable=True)

    app = FastAPI()
    bundle = _deferred_bundle()
    setup_admin_state(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pools.
        app,
        bundle,
        pg_pool=retired_pool,
        stream_pool=initial_stream,
        backend=initial_backend,
        redis_client=initial_redis,
    )
    app.include_router(bundle.router, prefix="/admin")

    # Simulate live rotation directly on app.state followed by retiring the old pool.
    app.state.taskq_pg_pool = rotated_pool
    app.state.taskq_stream_pool = rotated_stream
    app.state.taskq_backend = rotated_backend
    app.state.taskq_redis_client = rotated_redis
    await retired_pool.close()

    # Re-running setup_admin_state for the active bundle with no replacement args
    # must keep the live swaps, not resolve from construction-time bundle fields.
    setup_admin_state(app, bundle)

    assert app.state.taskq_pg_pool is rotated_pool
    assert app.state.taskq_stream_pool is rotated_stream
    assert app.state.taskq_backend is rotated_backend
    assert app.state.taskq_redis_client is rotated_redis
    # Only app.state moved: the bundle keeps the construction-time bindings it
    # was built with, so the next lifespan can bind its own resources.
    assert bundle.pg_pool is None
    assert bundle.stream_pool is None
    assert bundle.backend is None
    assert bundle.redis_client is None

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        page = await client.get("/admin/queues")
        assert page.status_code == 200, page.text[:200]
        assert "real-time mode" in page.text
        progress = await client.get(f"/admin/jobs/api/job/{new_uuid()}/state")
        assert progress.status_code == 200
        assert progress.json()["progress_seq"] == 2


def test_setup_publishes_exactly_the_canonical_state_inventory(
    stub_pool: _StubPool,
) -> None:
    """Readiness publishes the canonical inventory and nothing else.

    ``_ADMIN_STATE_ATTRS`` is what teardown sweeps, so a key the wiring
    publishes without joining it would survive into the next lifespan.
    ``taskq_listen_budget`` is the one key a live LISTEN stream creates.
    """

    class _RecordingState(State):
        def __init__(self) -> None:
            super().__init__()
            self.admin_writes: set[str] = set()

        def __setattr__(self, name: str, value: Any) -> None:
            super().__setattr__(name, value)
            if name.startswith("taskq_"):
                self.admin_writes.add(name)

    app = FastAPI()
    app.state = _RecordingState()
    setup_admin_state(app, _deferred_bundle(), pg_pool=stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.

    assert app.state.admin_writes == set(_ADMIN_STATE_ATTRS) - {"taskq_listen_budget"}


async def test_teardown_removes_every_state_binding_and_invalidates_the_caches(
    stub_pool: _StubPool,
) -> None:
    """Teardown is the symmetric half of readiness: every key in the canonical
    inventory goes (the LISTEN budget a live stream created included), the
    per-app caches are invalidated first so a surviving reference cannot serve
    a measurement from the lifespan that ended, and neither host state nor
    host-owned resources are touched."""
    app = FastAPI()
    pool = _ClosableStubPool(progress_seq=1)
    redis_client = _RedisProbe(reachable=True)
    app.state.host_setting = "host"
    app.state.settings = _HostSettings()  # the legacy name, a foreign type
    setup_admin_state(app, _deferred_bundle(), pg_pool=pool, redis_client=redis_client)

    # The only producer of the budget key is a live LISTEN stream.
    lease = await acquire_pool_listen_slot(app.state, pool, topic="queues")
    assert lease is not None
    assert hasattr(app.state, "taskq_listen_budget")

    published_offset = app.state.taskq_db_clock_offset
    published_health = app.state.taskq_redis_health_cache
    published_offset.seconds, published_offset.expires_at = 12.5, 1e9
    published_health.ok, published_health.expires_at = True, 1e9

    teardown_admin_state(app)

    assert not [attr for attr in _ADMIN_STATE_ATTRS if hasattr(app.state, attr)]
    assert (published_offset.seconds, published_offset.expires_at) == (0.0, 0.0)
    assert (published_health.ok, published_health.expires_at) == (False, 0.0)
    assert app.state.host_setting == "host"
    assert isinstance(app.state.settings, _HostSettings)
    assert pool.closed is False, "teardown must never close a host-owned pool"
    assert redis_client.aclose_calls == 0, "teardown must never close a host-owned client"
    lease.release()


def test_teardown_is_idempotent_and_safe_without_a_completed_setup(
    stub_pool: _StubPool,
) -> None:
    """Teardown deletes only keys that are present, so it is safe twice over,
    on an app that never ran setup, and after a setup that refused to start."""
    app = FastAPI()
    teardown_admin_state(app)
    teardown_admin_state(app)
    assert not [attr for attr in _ADMIN_STATE_ATTRS if hasattr(app.state, attr)]

    with pytest.raises(RuntimeError, match="no PostgreSQL pool"):
        setup_admin_state(app, _deferred_bundle())
    teardown_admin_state(app)
    assert not [attr for attr in _ADMIN_STATE_ATTRS if hasattr(app.state, attr)]

    setup_admin_state(app, _deferred_bundle(), pg_pool=stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    assert app.state.taskq_pg_pool is stub_pool


def test_teardown_restores_the_host_handlers_the_admin_displaced(
    stub_pool: _StubPool,
) -> None:
    """Uninstall is identity-checked, so the app's dispatch table comes back
    exactly as the host had it: the handlers setup displaced return, a handler
    the host registered afterwards keeps its slot, and the dropped middleware
    stack rebuilds on the next request."""

    def host_http_handler(request: Request, exc: Exception) -> PlainTextResponse:
        status = getattr(exc, "status_code", 500)
        return PlainTextResponse("host http", status_code=status)

    def host_validation_handler(request: Request, exc: Exception) -> PlainTextResponse:
        return PlainTextResponse("host validation", status_code=422)

    app = FastAPI()
    app.add_exception_handler(StarletteHTTPException, host_http_handler)
    app.add_exception_handler(TimeoutError, host_http_handler)
    host_handlers = dict(app.exception_handlers)

    bundle = _deferred_bundle()
    setup_admin_state(app, bundle, pg_pool=stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    app.include_router(bundle.router, prefix="/admin")
    # Registered after setup: this slot is the host's from now on.
    app.add_exception_handler(RequestValidationError, host_validation_handler)

    @app.get("/host-teapot")
    def host_teapot() -> None:  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator.
        raise StarletteHTTPException(status_code=418, detail="teapot")

    client = TestClient(app)
    assert client.get("/admin/queues").status_code == 200
    assert app.middleware_stack is not None
    # The installation is in force: it displaced the host's slot and claimed
    # keys the host had none for. Without this the equality below would hold
    # just as well if setup had installed nothing.
    assert app.exception_handlers[StarletteHTTPException] is not host_http_handler
    assert AdminPoolUnavailableError in app.exception_handlers

    teardown_admin_state(app)

    assert app.exception_handlers == {
        **host_handlers,
        RequestValidationError: host_validation_handler,
    }
    assert app.middleware_stack is None, "the stack that snapshotted the wrappers is dropped"
    teapot = client.get("/host-teapot")
    assert teapot.status_code == 418
    assert teapot.text == "host http", "the rebuilt stack must dispatch to the host's own handler"


def test_teardown_drops_the_live_stack_when_host_replaces_every_admin_handler(
    stub_pool: _StubPool,
) -> None:
    """A host may take over every exception slot after the admin is mounted.

    Uninstall still removes a live installation and must drop the middleware
    stack that snapshotted its wrappers, even though no slot needs restoring.
    """
    app = FastAPI()
    bundle = _deferred_bundle()
    setup_admin_state(app, bundle, pg_pool=stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    app.include_router(bundle.router, prefix="/admin")
    client = TestClient(app)
    assert client.get("/admin/queues").status_code == 200
    assert app.middleware_stack is not None

    def host_handler(_request: Request, _exc: Exception) -> PlainTextResponse:
        return PlainTextResponse("host", status_code=500)

    installed_keys = tuple(app.state.taskq_exception_handlers.installed)
    assert installed_keys
    for exc_type in installed_keys:
        app.add_exception_handler(exc_type, host_handler)

    teardown_admin_state(app)

    assert all(app.exception_handlers[key] is host_handler for key in installed_keys)
    assert not hasattr(app.state, "taskq_exception_handlers")
    assert app.middleware_stack is None


def test_a_deferred_bundle_serves_repeated_lifespans_over_fresh_pools() -> None:
    """The embedded shape the guide documents - one bundle built before any
    pool exists, mounted once, set up and torn down by each lifespan - runs two
    consecutive lifespans over fresh pools.

    The first lifespan's bindings must not read as a rebinding of the bundle,
    nothing from it (admin state, exception-handler installation, LISTEN
    budget) may reach the second, and neither lifespan's pool is closed here.
    """
    app = FastAPI()
    bundle = _deferred_bundle()
    app.include_router(bundle.router, prefix="/admin")
    pools = [_ClosableStubPool(progress_seq=1), _ClosableStubPool(progress_seq=2)]
    started: list[int] = []

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncGenerator[None]:
        index = len(started)
        setup_admin_state(application, bundle, pg_pool=pools[index])  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        started.append(index)
        assert not hasattr(application.state, "taskq_listen_budget"), (
            "this lifespan must start with a clean LISTEN budget, not the "
            "semaphore the previous lifespan's event loop bound"
        )
        lease = await acquire_pool_listen_slot(application.state, pools[index], topic="queues")
        assert lease is not None
        lease.release()
        try:
            yield
        finally:
            teardown_admin_state(application)

    app.router.lifespan_context = lifespan
    host_handlers = dict(app.exception_handlers)

    for index, pool in enumerate(pools):
        with TestClient(app) as client:
            assert app.state.taskq_pg_pool is pool
            # The admin's own installation is in force this lifespan, so the
            # restored table asserted below is a real restoration.
            assert app.state.taskq_exception_handlers is not None
            assert (
                app.exception_handlers[StarletteHTTPException]
                is not host_handlers[StarletteHTTPException]
            )
            page = client.get("/admin/queues")
            assert page.status_code == 200, page.text[:200]
            progress = client.get(f"/admin/jobs/api/job/{new_uuid()}/state")
            assert progress.status_code == 200, progress.text[:200]
            assert progress.json()["progress_seq"] == index + 1

        assert started == list(range(index + 1))
        assert app.exception_handlers == host_handlers
        assert not [attr for attr in _ADMIN_STATE_ATTRS if hasattr(app.state, attr)]
        assert pool.closed is False, "teardown must never close a host-owned pool"


async def test_a_deferred_bundle_rebinds_to_a_fresh_client_after_teardown() -> None:
    """Readiness-time client bindings are per lifespan too: teardown releases
    the app's reference without closing the client, so the same deferred bundle
    accepts a fresh client and serves from its pool on the next setup."""
    app = FastAPI()
    bundle = _deferred_bundle()
    app.include_router(bundle.router, prefix="/admin")
    pools = [_ClosableStubPool(progress_seq=1), _ClosableStubPool(progress_seq=2)]
    clients = [TaskQ(pool=pool, schema="taskq") for pool in pools]  # type: ignore[arg-type]  # Why: caller-owned test pools.
    for client in clients:
        await client.open()

    try:
        for index, client in enumerate(clients):
            setup_admin_state(app, bundle, client=client)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as http_client:
                progress = await http_client.get(f"/admin/jobs/api/job/{new_uuid()}/state")
            assert progress.status_code == 200, progress.text[:200]
            assert progress.json()["progress_seq"] == index + 1

            teardown_admin_state(app)

            assert bundle.client is None
            assert not hasattr(app.state, "taskq_client")
            assert client.pg_pool is pools[index], "teardown must not close the host's client"
    finally:
        teardown_admin_state(app)
        for client in clients:
            await client.close()


@pytest.mark.parametrize("supplied", ["pg_pool", "client"], ids=["pool", "client"])
@pytest.mark.parametrize(
    "bind_at_readiness", [False, True], ids=["construction-time", "readiness-time"]
)
async def test_rebinding_a_bound_bundle_to_another_resource_is_refused(
    supplied: str, bind_at_readiness: bool, stub_pool: _StubPool
) -> None:
    """A bundle already bound to a pool (or a client) cannot be rebound to a
    different one: the router would be split between two live resources.
    Repeating the same object is the supported no-op, whether the original
    binding came from construction or the active lifespan's readiness call."""
    app = FastAPI()
    if supplied == "pg_pool":
        bundle = _deferred_bundle(pg_pool=None if bind_at_readiness else stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        setup_admin_state(
            app,
            bundle,
            pg_pool=stub_pool if bind_at_readiness else None,
        )
        setup_admin_state(app, bundle, pg_pool=stub_pool)  # pyright: ignore[reportArgumentType]  # same object: allowed
        with pytest.raises(ValueError, match="already bound to a PostgreSQL pool"):
            setup_admin_state(app, bundle, pg_pool=_StubPool())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        return

    tq = TaskQ(pool=_StubPool(), schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    other = TaskQ(pool=_StubPool(), schema="taskq")  # type: ignore[arg-type]  # Why: as above.
    await tq.open()
    await other.open()
    try:
        bundle = _deferred_bundle(client=None if bind_at_readiness else tq)
        setup_admin_state(app, bundle, client=tq if bind_at_readiness else None)
        setup_admin_state(app, bundle, client=tq)
        with pytest.raises(ValueError, match="already serves from a TaskQ client"):
            setup_admin_state(app, bundle, client=other)
    finally:
        await tq.close()
        await other.close()


def test_setup_without_any_pool_fails_fast() -> None:
    """A deferred client-less bundle whose readiness call binds no pool stops
    the host at startup instead of serving pages with nothing to read."""
    app = FastAPI()
    with pytest.raises(RuntimeError, match="no PostgreSQL pool"):
        setup_admin_state(app, _deferred_bundle())


def test_setup_refuses_an_unopened_client() -> None:
    """The readiness boundary is where an unopened client must surface: the
    pages would otherwise fail on the first request instead of at startup."""
    app = FastAPI()
    bundle = _deferred_bundle(client=TaskQ(pool=_StubPool(), schema="taskq"))  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    with pytest.raises(RuntimeError, match="not open"):
        setup_admin_state(app, bundle)


@pytest.mark.parametrize(
    ("resource", "value"),
    [
        pytest.param("pg_pool", _StubPool(), id="pool"),
        pytest.param("backend", StubBackend(), id="backend"),
        pytest.param("redis_client", object(), id="redis-client"),
    ],
)
def test_setup_refuses_a_client_alongside_resources_it_owns(resource: str, value: Any) -> None:
    """A client carries its own pool, backend, and Redis client: supplying any
    of them at readiness would leave two live resources competing."""
    app = FastAPI()
    bundle = _deferred_bundle(client=TaskQ(pool=_StubPool(), schema="taskq"))  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    with pytest.raises(ValueError, match=f"client= supplies its own {resource}"):
        setup_admin_state(app, bundle, **{resource: value})


def test_setup_refuses_a_client_on_another_schema(stub_pool: _StubPool) -> None:
    """The bundle's SQL and state schema are fixed at construction, so a
    client that reads another schema is refused at readiness."""
    app = FastAPI()
    bundle = _deferred_bundle()  # schema "taskq"
    tq = TaskQ(pool=_StubPool(), schema="other_schema")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    with pytest.raises(ValueError, match="does not match this bundle's schema"):
        setup_admin_state(app, bundle, client=tq)


class _ClosableStubPool(_StubPool):
    """A render-capable pool that refuses checkouts after its owner closes it.

    It also answers asyncpg's size accessors, so a LISTEN-slot acquisition can
    price its budget against it (a real pool always can).
    """

    def __init__(self, *, progress_seq: int) -> None:
        super().__init__()
        self.closed = False
        self.scripts["SELECT progress_state, progress_seq, status"] = [
            {
                "progress_state": {"step": progress_seq},
                "progress_seq": progress_seq,
                "status": "running",
            }
        ]

    def get_max_size(self) -> int:
        return 4

    def get_size(self) -> int:
        return 1

    def get_idle_size(self) -> int:
        return 1

    def acquire(self, *, timeout: float | None = None) -> Any:
        if self.closed:
            raise RuntimeError("pool is closed")
        return super().acquire(timeout=timeout)

    async def close(self) -> None:
        self.closed = True

    def terminate(self) -> None:
        self.closed = True


async def test_client_wiring_follows_pool_rotation_across_admin_and_progress() -> None:
    """An already-mounted client-wired router resolves the replacement pool
    after ``reload_credentials()`` instead of retaining the closed original."""
    pools = [_ClosableStubPool(progress_seq=1), _ClosableStubPool(progress_seq=2)]
    built: list[_ClosableStubPool] = []

    async def pool_factory() -> _ClosableStubPool:
        pool = pools[len(built)]
        built.append(pool)
        return pool

    tq = TaskQ(pool_factory=pool_factory, schema="taskq")
    await tq.open()
    try:
        app = FastAPI()
        bundle = _deferred_bundle(client=tq)
        setup_admin_state(app, bundle)
        app.include_router(bundle.router, prefix="/admin")

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            assert (await client.get("/admin/queues")).status_code == 200
            first = await client.get(f"/admin/jobs/api/job/{new_uuid()}/state")
            assert first.status_code == 200
            assert first.json()["progress_seq"] == 1

            await tq.reload_credentials()

            assert pools[0].closed
            assert get_pg_pool(_request_for(app)) is pools[1]
            assert (await client.get("/admin/queues")).status_code == 200
            rotated = await client.get(f"/admin/jobs/api/job/{new_uuid()}/state")
            assert rotated.status_code == 200
            assert rotated.json()["progress_seq"] == 2
    finally:
        await tq.close()


async def test_client_wiring_serves_from_the_live_client_resources() -> None:
    """``client=`` writes the client and clears the raw resource keys; the
    page dependencies and the rendered mode badge read the client's own pool
    and Redis handle on every request."""
    redis_probe = _RedisProbe(reachable=True)
    tq = TaskQ(pool=_StubPool(), schema="taskq", redis_client=redis_probe)  # type: ignore[arg-type]  # Why: caller-owned resources at construction, the established convention.
    await tq.open()
    try:
        app = FastAPI()
        bundle = _deferred_bundle(client=tq)
        setup_admin_state(app, bundle)
        app.include_router(bundle.router, prefix="/admin")

        assert app.state.taskq_client is tq
        assert app.state.taskq_pg_pool is None
        assert app.state.taskq_backend is None
        assert app.state.taskq_redis_client is None
        assert get_pg_pool(_request_for(app)) is tq.pg_pool
        assert resolve_live_backend(app.state) is tq.backend
        assert isinstance(get_backend(_request_for(app)), PostgresMutationView)
        assert get_redis_client(_request_for(app)) is redis_probe

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.get("/admin/queues")
        assert response.status_code == 200, response.text[:200]
        assert "real-time mode" in response.text, (
            "the client's Redis handle must reach the rendered mode badge"
        )
        assert redis_probe.ping_calls >= 1
    finally:
        await tq.close()


async def test_client_wiring_publishes_a_dedicated_stream_pool_and_normalizes_the_clients_pool() -> (
    None
):
    """With ``client=``, a separate ``stream_pool`` is published for the LISTEN
    transport while the primary pool stays the client's; naming the client's own
    pool as the stream pool is shared mode and publishes ``None``."""
    tq = TaskQ(pool=_StubPool(), schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    await tq.open()
    try:
        dedicated = _StubPool()
        dedicated_app = FastAPI()
        dedicated_bundle = _deferred_bundle(client=tq)
        setup_admin_state(dedicated_app, dedicated_bundle, stream_pool=dedicated)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        assert dedicated_app.state.taskq_stream_pool is dedicated
        assert get_stream_pool(_request_for(dedicated_app)) is dedicated

        shared_app = FastAPI()
        shared_bundle = _deferred_bundle(client=tq)
        setup_admin_state(shared_app, shared_bundle, stream_pool=tq.pg_pool)
        assert shared_app.state.taskq_stream_pool is None, (
            "the client's own pool is not a second pool: the streams share it"
        )
        assert get_stream_pool(_request_for(shared_app)) is tq.pg_pool
    finally:
        await tq.close()


async def test_client_wiring_serves_redis_opened_from_the_clients_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ``redis_url``-opened client is as live a handle as a caller-supplied
    one: the badge reads real-time mode from it."""
    import redis.asyncio as redis_async

    redis_probe = _RedisProbe(reachable=True)
    monkeypatch.setattr(redis_async, "from_url", lambda *a, **kw: redis_probe)
    tq = TaskQ(pool=_StubPool(), schema="taskq", redis_url="redis://localhost:6379/0")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    await tq.open()
    try:
        app = FastAPI()
        bundle = _deferred_bundle(client=tq)
        setup_admin_state(app, bundle)
        app.include_router(bundle.router, prefix="/admin")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.get("/admin/queues")
        assert response.status_code == 200, response.text[:200]
        assert "real-time mode" in response.text
    finally:
        await tq.close()


async def test_closed_client_fails_closed_across_the_admin_surfaces(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Closing the client is the same outage to a caller as a dead database:
    every admin and nested-progress route answers ``503`` with
    ``postgres_unavailable`` (branded page ``Retry-After: 5``, machine
    envelope ``Retry-After: 2``) and the dependencies refuse - never a stale
    pool, and never a 500."""
    tq = TaskQ(pool=_StubPool(), schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    await tq.open()
    app = FastAPI()
    bundle = _deferred_bundle(client=tq)
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    await tq.close()

    for dependency in (get_pg_pool, get_backend, get_redis_client):
        with pytest.raises(AdminPoolUnavailableError):
            dependency(_request_for(app))

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        page = await client.get("/admin/queues", headers={"Accept": "text/html"})
        assert page.status_code == 503, page.text[:200]
        assert "unreachable" in page.text
        assert page.headers["retry-after"] == "5"

        envelope = await client.get("/admin/jobs/count")
        assert envelope.status_code == 503
        assert envelope.json() == {"detail": "postgres_unavailable"}
        assert envelope.headers["retry-after"] == "2"

        for path in (
            f"/admin/jobs/api/job/{new_uuid()}/state",
            f"/admin/jobs/api/job/{new_uuid()}/progress/stream",
        ):
            progress = await client.get(path)
            assert progress.status_code == 503
            assert progress.json() == {"detail": "postgres_unavailable"}
            assert progress.headers["retry-after"] == "2"

    assert _admin_outage_logs(structlog_capture), (
        "a closed client must leave the operator the same outage trace a dead database does"
    )


def test_namespaced_wiring_never_falls_back_to_legacy_resources() -> None:
    """A TaskQ namespace marker makes its lifecycle authoritative.

    Legacy resources are a compatibility path for bare apps, not a fallback
    that can silently pair deferred TaskQ wiring with another database.
    """
    app = FastAPI()
    app.state.taskq_client = None
    app.state.pg_pool = object()
    app.state.backend = object()
    app.state.redis_client = object()

    with pytest.raises(AdminPoolUnavailableError):
        get_pg_pool(_request_for(app))
    assert get_backend(_request_for(app)) is None
    assert get_redis_client(_request_for(app)) is None


def test_a_client_failure_that_is_not_its_lifecycle_state_propagates() -> None:
    """Only the client's not-open lifecycle error is the outage: an unrelated
    RuntimeError raised around it is a bug and must not be dressed as a 503."""

    class _FailingClient:
        schema = "taskq"

        @property
        def pg_pool(self) -> Any:
            raise RuntimeError("a host bug, not a lifecycle state")

    app = FastAPI()
    app.state.taskq_client = _FailingClient()
    app.state.taskq_pg_pool = None

    with pytest.raises(RuntimeError) as raised:
        get_pg_pool(_request_for(app))
    assert not isinstance(raised.value, AdminPoolUnavailableError)


async def test_switching_bundle_modes_clears_the_opposite_state_keys() -> None:
    """Installing a rebuilt bundle in the other wiring mode replaces the state
    completely: no key from the previous mode survives to be read by a route."""
    tq = TaskQ(pool=_StubPool(), schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    await tq.open()
    try:
        app = FastAPI()
        raw_backend = StubBackend()
        raw_redis = object()
        raw_bundle = _deferred_bundle(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
            pg_pool=_StubPool(),
            schema="taskq",
            backend=raw_backend,
            redis_client=raw_redis,
        )
        setup_admin_state(app, raw_bundle)
        assert app.state.taskq_client is None
        assert app.state.taskq_pg_pool is raw_bundle.pg_pool
        assert app.state.taskq_backend is raw_backend
        assert app.state.taskq_redis_client is raw_redis

        setup_admin_state(app, _deferred_bundle(client=tq))
        assert app.state.taskq_client is tq
        assert app.state.taskq_pg_pool is None
        assert app.state.taskq_backend is None
        assert app.state.taskq_redis_client is None

        rebuilt_backend = StubBackend()
        rebuilt_redis = object()
        rebuilt_raw = _deferred_bundle(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
            pg_pool=_StubPool(),
            schema="other_schema",
            backend=rebuilt_backend,
            redis_client=rebuilt_redis,
        )
        setup_admin_state(app, rebuilt_raw)
        assert app.state.taskq_client is None
        assert app.state.taskq_pg_pool is rebuilt_raw.pg_pool
        assert app.state.taskq_backend is rebuilt_backend
        assert app.state.taskq_redis_client is rebuilt_redis
        assert app.state.taskq_schema == "other_schema"
    finally:
        await tq.close()


async def test_rebuilt_bundle_schema_reaches_nested_progress_reads() -> None:
    """Replacing a mounted bundle must move nested progress onto its schema.

    The routes stay registered while ``setup_admin_state`` replaces their live
    wiring; reading the replacement pool through the retired schema would split
    the progress endpoint from every other admin read.
    """

    def pool_answering(schema: str, progress_seq: int) -> _StubPool:
        return _StubPool(
            scripts={
                f'SELECT progress_state, progress_seq, status FROM "{schema}".jobs': [  # noqa: S608  # Why: fixture SQL keyed by the test's fixed schema labels; no external input.
                    {
                        "progress_state": {},
                        "progress_seq": progress_seq,
                        "status": "running",
                    }
                ]
            }
        )

    app = FastAPI()
    original = _deferred_bundle(pg_pool=pool_answering("taskq", 1))
    setup_admin_state(app, original)
    app.include_router(original.router, prefix="/admin")

    replacement_pool = pool_answering("other_schema", 2)
    replacement_pool.scripts['SELECT progress_state, progress_seq, status FROM "taskq".jobs'] = [
        {"progress_state": {}, "progress_seq": 1, "status": "running"}
    ]
    replacement = _deferred_bundle(pg_pool=replacement_pool, schema="other_schema")
    setup_admin_state(app, replacement)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(f"/admin/jobs/api/job/{new_uuid()}/state")

    assert response.status_code == 200
    assert response.json()["progress_seq"] == 2


# ── Custom CSRF-protected host routes ─────────────────────────────────
# A host adds its own form routes to the embedded admin by registering them
# on ``bundle.router`` before ``app.include_router(...)``: every route on the
# admin router is served through the admin's CSRF route class, so the first
# GET mints the synchronizer token and its HttpOnly cookie, and the host's
# POST validates the pair with the public ``validate_csrf`` dependency. The
# CSRF check is protection only: it is independent of authentication and of
# ``TASKQ_ADMIN_ACTIONS_ENABLED`` (a host route's policy is the host's own).


_CSRF_COOKIE_NAME = "taskq_csrf_token"

# The host auth gate's own refusal status, distinct from the CSRF 403 so a
# test can tell which boundary answered.
_HOST_AUTH_STATUS = 401


def _custom_csrf_form_app(monkeypatch: pytest.MonkeyPatch) -> TestClient:
    """A host app whose admin mount carries a custom GET→POST form route.

    Builds the bundle the deferred way (no pool yet), registers the custom
    routes on ``bundle.router`` before the include, and mounts at ``/admin``.
    The bundle also carries the host's own auth gate (a header check
    answering 401), so the tests can prove the auth boundary and the CSRF
    boundary refuse independently of each other on routes registered after
    ``create_router``.
    """
    # The custom POST must succeed with actions disabled: its policy is the
    # host's own, never the admin's ``TASKQ_ADMIN_ACTIONS_ENABLED``.
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "false")

    def require_host_session(request: Request) -> None:
        if request.headers.get("X-Host-Session") != "secret":
            raise HTTPException(status_code=_HOST_AUTH_STATUS, detail="host auth required")

    bundle = create_router(base_path="/admin", auth_dependency=require_host_session)

    @bundle.router.get("/broadcast")
    def broadcast_form(token: Annotated[str, Depends(get_csrf_token)]) -> HTMLResponse:  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        return HTMLResponse(
            '<form method="post" action="/admin/broadcast">'
            f'<input type="hidden" name="csrf_token" value="{escape(token)}">'
            '<label for="broadcast-message">Message</label>'
            '<input id="broadcast-message" name="message">'
            '<button type="submit">Send</button></form>'
        )

    @bundle.router.post("/broadcast")
    async def broadcast(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator.
        _csrf: Annotated[None, Depends(validate_csrf)],
    ) -> PlainTextResponse:
        return PlainTextResponse("broadcast accepted")

    app = FastAPI()
    setup_admin_state(app, bundle, pg_pool=_StubPool())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    app.include_router(bundle.router, prefix="/admin")
    return TestClient(app, headers={"X-Host-Session": "secret"})


def _rendered_token(form_html: str) -> str:
    """The token the form's hidden field carries."""
    return form_html.split('name="csrf_token" value="', 1)[1].split('"', 1)[0]


def test_custom_csrf_form_route_mints_matching_token_and_cookie_on_first_get(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The first GET on a custom admin-router route mints the CSRF cookie and
    renders a token that matches it, via the public ``get_csrf_token``."""
    client = _custom_csrf_form_app(monkeypatch)

    response = client.get("/admin/broadcast")

    assert response.status_code == 200
    assert _rendered_token(response.text) == response.cookies[_CSRF_COOKIE_NAME]


def test_custom_csrf_form_escapes_an_existing_cookie_before_rendering(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A caller-supplied CSRF cookie is untrusted input to the HTML attribute;
    the form must render its escaped text, never markup from the cookie."""
    client = _custom_csrf_form_app(monkeypatch)
    client.cookies.set(_CSRF_COOKIE_NAME, '"><script>alert(1)</script>')

    response = client.get("/admin/broadcast")

    assert response.status_code == 200
    assert "<script>alert(1)</script>" not in response.text
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in response.text


def test_custom_csrf_post_with_matching_token_succeeds_while_actions_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A POST carrying the minted token and cookie is accepted even with
    ``TASKQ_ADMIN_ACTIONS_ENABLED=false``: the actions gate governs the
    admin's own mutation routes, never a host's custom CSRF-protected one."""
    client = _custom_csrf_form_app(monkeypatch)
    token = _rendered_token(client.get("/admin/broadcast").text)

    response = client.post(
        "/admin/broadcast",
        data={"csrf_token": token},
        headers={"X-Host-Session": "secret"},
    )

    assert response.status_code == 200
    assert response.text == "broadcast accepted"


@pytest.mark.parametrize(
    "submission",
    [
        pytest.param({}, id="missing-form-token"),
        pytest.param({"csrf_token": "stale"}, id="token-not-the-minted-one"),
    ],
)
def test_custom_csrf_post_without_the_minted_token_is_refused(
    monkeypatch: pytest.MonkeyPatch, submission: dict[str, str]
) -> None:
    """A POST whose form token is missing or does not match the cookie is a
    403, even from an authenticated caller: passing the host's auth gate
    never vouches for the CSRF token."""
    client = _custom_csrf_form_app(monkeypatch)
    client.get("/admin/broadcast")  # mint the cookie; submit a token that isn't its pair

    response = client.post(
        "/admin/broadcast", data=submission, headers={"X-Host-Session": "secret"}
    )

    assert response.status_code == 403


def test_custom_csrf_post_without_the_cookie_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A POST with a valid-shaped token but no CSRF cookie is a 403: the
    synchronizer pattern needs both halves."""
    client = _custom_csrf_form_app(monkeypatch)
    token = _rendered_token(client.get("/admin/broadcast").text)
    client.cookies.clear()

    response = client.post(
        "/admin/broadcast",
        data={"csrf_token": token},
        headers={"X-Host-Session": "secret"},
    )

    assert response.status_code == 403


def test_custom_csrf_post_with_empty_token_halves_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An empty cookie and empty form field are missing tokens, not a
    matching pair that should pass the synchronizer check."""
    client = _custom_csrf_form_app(monkeypatch)

    response = client.post(
        "/admin/broadcast",
        data={"csrf_token": ""},
        headers={"Cookie": "taskq_csrf_token=", "X-Host-Session": "secret"},
    )

    assert response.status_code == 403


def test_custom_csrf_post_with_a_non_ascii_cookie_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A malformed non-ASCII cookie is a CSRF refusal, not a 500 from the
    constant-time comparison's ASCII-only string input contract."""
    client = _custom_csrf_form_app(monkeypatch)

    response = client.post(
        "/admin/broadcast",
        data={"csrf_token": "é"},
        # Raw bytes reach Starlette without the client's ASCII header guard;
        # a malformed cookie is still untrusted input to the validator.
        headers=[(b"Cookie", b"taskq_csrf_token=\xe9"), (b"X-Host-Session", b"secret")],
    )

    assert response.status_code == 403


def test_custom_csrf_post_with_invalid_authentication_gets_the_auth_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A POST with the minted token but an invalid host credential gets the
    host auth gate's own refusal: a valid CSRF token never vouches for the
    caller's identity, so the two boundaries stay independent."""
    client = _custom_csrf_form_app(monkeypatch)
    token = _rendered_token(client.get("/admin/broadcast").text)

    response = client.post(
        "/admin/broadcast", data={"csrf_token": token}, headers={"X-Host-Session": "invalid"}
    )

    assert response.status_code == _HOST_AUTH_STATUS
    assert response.text != "broadcast accepted"


# ── Host exception handling outside the admin mount ──────────────────────
# Outside the admin base path the host's own exception handling must stay in
# force: a host route's failure is the host's to answer (or the server's 500),
# never the admin's "queue database is unreachable" page, and never a false
# ``admin-postgres-unavailable`` log line.

# Non-standard statuses so "the host handler answered" is unmistakable in a
# response: no admin or Starlette surface can produce them by accident.
_HOST_HANDLED_STATUS = 559
_HOST_OUTER_STATUS = 560


def _mount_admin(
    app: FastAPI, *, base_path: str = "/admin", pool: Any | None = None
) -> AdminBundle:
    """Mount the admin router on *app* the way the embedding contract prescribes."""
    bundle = create_router(
        pool if pool is not None else _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        base_path=base_path,
    )
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix=base_path)
    return bundle


def _admin_outage_logs(capture: list[structlog.types.EventDict]) -> list[Any]:
    """Admin Postgres-outage events, whether correctly or incorrectly emitted."""
    return [e for e in capture if e["event"] == "admin-postgres-unavailable"]


class _AsyncCallableHandler:
    """A handler object whose ``__call__`` is async: Starlette's other async shape."""

    def __init__(self, calls: list[str], marker: str) -> None:
        self._calls = calls
        self._marker = marker

    async def __call__(self, _request: Request, exc: Exception) -> PlainTextResponse:
        self._calls.append(type(exc).__name__)
        return PlainTextResponse(self._marker, _HOST_HANDLED_STATUS)


@pytest.mark.parametrize(
    ("handler_type", "raised"),
    [
        (OSError, TimeoutError),
        (TimeoutError, TimeoutError),
        (ConnectionError, ConnectionError),
        (asyncpg.exceptions.InterfaceError, asyncpg.exceptions.InterfaceError),
    ],
    ids=["oserror-superclass", "timeout-exact", "connection-exact", "asyncpg-pool-family"],
)
@pytest.mark.parametrize(
    "shape", ["sync-function", "async-function", "async-callable", "partial-async-callable"]
)
def test_host_handler_answers_host_failures_outside_the_admin_mount(
    handler_type: type[Exception],
    raised: type[Exception],
    shape: str,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A host handler keeps answering its own routes, by exact type and by
    superclass (``OSError`` for a ``TimeoutError``), in each handler shape
    Starlette dispatches - instead of the admin's Postgres-outage 503 and its
    misleading log line."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    calls: list[str] = []
    marker = f"host-handled:{handler_type.__name__}"

    def host_sync_handler(_request: Request, exc: Exception) -> PlainTextResponse:
        calls.append(type(exc).__name__)
        return PlainTextResponse(marker, _HOST_HANDLED_STATUS)

    async def host_async_handler(_request: Request, exc: Exception) -> PlainTextResponse:
        calls.append(type(exc).__name__)
        return PlainTextResponse(marker, _HOST_HANDLED_STATUS)

    handler: Any = {
        "sync-function": host_sync_handler,
        "async-function": host_async_handler,
        "async-callable": _AsyncCallableHandler(calls, marker),
        "partial-async-callable": partial(_AsyncCallableHandler(calls, marker)),
    }[shape]

    app = FastAPI()
    app.add_exception_handler(handler_type, handler)

    @app.get("/host/failure")
    async def host_failure() -> None:
        raise raised("host route failed")

    _mount_admin(app)

    resp = TestClient(app, raise_server_exceptions=False).get("/host/failure")
    assert resp.status_code == _HOST_HANDLED_STATUS, resp.text[:200]
    assert resp.text == marker
    assert calls == [raised.__name__], "the host handler answers once, not once per wrapper"
    assert not _admin_outage_logs(structlog_capture)


def test_host_http_exception_handler_answers_outside_the_admin_mount(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A host's own ``HTTPException`` handler is not shadowed by the admin's."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    def host_http_handler(_request: Request, exc: StarletteHTTPException) -> JSONResponse:
        return JSONResponse({"handled_by": "host"}, status_code=exc.status_code)

    app = FastAPI()
    app.add_exception_handler(StarletteHTTPException, host_http_handler)

    @app.get("/host/teapot")
    async def host_teapot() -> None:
        raise HTTPException(status_code=418, detail="teapot")

    _mount_admin(app)

    resp = TestClient(app, raise_server_exceptions=False).get("/host/teapot")
    assert resp.status_code == 418
    assert resp.json() == {"handled_by": "host"}
    assert not _admin_outage_logs(structlog_capture)


def test_host_validation_error_handler_answers_outside_the_admin_mount(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A host's own ``RequestValidationError`` handler is not shadowed either."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    def host_validation_handler(_request: Request, _exc: RequestValidationError) -> JSONResponse:
        return JSONResponse({"handled_by": "host"}, status_code=422)

    app = FastAPI()
    app.add_exception_handler(RequestValidationError, host_validation_handler)

    @app.get("/host/validated")
    async def host_validated(count: int) -> dict[str, int]:
        return {"count": count}

    _mount_admin(app)

    resp = TestClient(app, raise_server_exceptions=False).get(
        "/host/validated", params={"count": "not-an-int"}
    )
    assert resp.status_code == 422
    assert resp.json() == {"handled_by": "host"}


def test_sibling_prefix_of_the_admin_mount_keeps_host_error_handling(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """The admin mount's prefix is a path segment: mounted at ``/admin``, the
    host's ``/administrator`` routes are outside it and keep their own
    handling."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    def host_os_handler(_request: Request, _exc: OSError) -> PlainTextResponse:
        return PlainTextResponse("host-os", _HOST_HANDLED_STATUS)

    app = FastAPI()
    app.add_exception_handler(OSError, host_os_handler)

    @app.get("/administrator/status")
    async def administrator_status() -> None:
        raise TimeoutError("administrator probe timed out")

    _mount_admin(app, base_path="/admin")

    resp = TestClient(app, raise_server_exceptions=False).get("/administrator/status")
    assert resp.status_code == _HOST_HANDLED_STATUS, resp.text[:200]
    assert resp.text == "host-os"
    assert not _admin_outage_logs(structlog_capture)


def test_unhandled_host_failure_answers_a_500_not_the_admin_outage_page(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """With no matching host handler, a host failure reaches
    ``ServerErrorMiddleware`` as a plain 500 - never the admin's
    ``503 postgres_unavailable`` envelope, and with no admin log line."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    app = FastAPI()

    @app.get("/host/unhandled")
    async def host_unhandled() -> None:
        raise TimeoutError("host route failed")

    _mount_admin(app)

    resp = TestClient(app, raise_server_exceptions=False).get("/host/unhandled")
    assert resp.status_code == 500
    assert "postgres_unavailable" not in resp.text
    assert "retry-after" not in resp.headers
    assert not _admin_outage_logs(structlog_capture)


@pytest.mark.parametrize("handler_key", [Exception, 500], ids=["exception", "status-500"])
def test_host_outer_error_handler_is_never_claimed_by_the_admin(
    handler_key: int | type[Exception],
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Starlette hands the ``Exception``/``500`` handler to
    ``ServerErrorMiddleware``. Installing the admin must never claim that slot:
    a Postgres-family failure the host does not handle internally still reaches
    the host's own outer handler."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    calls: list[str] = []

    def host_outer_handler(_request: Request, exc: Exception) -> PlainTextResponse:
        calls.append(type(exc).__name__)
        return PlainTextResponse("host-outer", _HOST_OUTER_STATUS)

    app = FastAPI()
    app.add_exception_handler(handler_key, host_outer_handler)

    @app.get("/host/crash")
    async def host_crash() -> None:
        raise TimeoutError("host route timed out")

    _mount_admin(app, pool=UnreachablePgPool())

    resp = TestClient(app, raise_server_exceptions=False).get("/host/crash")
    assert resp.status_code == _HOST_OUTER_STATUS
    assert resp.text == "host-outer"
    assert calls == ["TimeoutError"]
    assert not _admin_outage_logs(structlog_capture)


def test_host_status_code_handler_keeps_starlettes_precedence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An integer status-code handler is Starlette's own: ``ExceptionMiddleware``
    applies it before any exception-type handler, so a host's 404 handler
    answers its routes and - by that precedence, not by the admin's choice -
    an admin 404 too. The admin registers no status-code handlers; its branded
    page covers the statuses the host has not claimed."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    def host_404_handler(_request: Request, _exc: Exception) -> PlainTextResponse:
        return PlainTextResponse("host-status-404", _HOST_HANDLED_STATUS)

    app = FastAPI()
    app.add_exception_handler(404, host_404_handler)
    _mount_admin(app)

    client = TestClient(app, raise_server_exceptions=False)
    host_side = client.get("/no-such-host-page", headers={"Accept": "text/html"})
    assert host_side.status_code == _HOST_HANDLED_STATUS
    assert host_side.text == "host-status-404"

    admin_side = client.get("/admin/no-such-page", headers={"Accept": "text/html"})
    assert admin_side.status_code == _HOST_HANDLED_STATUS
    assert admin_side.text == "host-status-404"


def test_admin_error_surfaces_win_inside_the_admin_mount(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Even when the host installs its own handlers, admin requests keep the
    admin's surfaces: the branded self-retrying 503 page, the machine 503
    envelope with ``Retry-After``, branded 400/404/422 pages, and 405."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    def host_os_handler(_request: Request, _exc: OSError) -> PlainTextResponse:
        return PlainTextResponse("host-os", _HOST_HANDLED_STATUS)

    def host_http_handler(_request: Request, exc: StarletteHTTPException) -> JSONResponse:
        return JSONResponse({"handled_by": "host"}, status_code=exc.status_code)

    app = FastAPI()
    app.add_exception_handler(OSError, host_os_handler)
    app.add_exception_handler(StarletteHTTPException, host_http_handler)
    _mount_admin(app, pool=UnreachablePgPool())

    client = TestClient(app, raise_server_exceptions=False)

    page = client.get("/admin/queues", headers={"Accept": "text/html"})
    assert page.status_code == 503, page.text[:200]
    assert "unreachable" in page.text
    assert '<meta http-equiv="refresh"' in page.text, "the branded page must retry itself"
    assert "host-os" not in page.text
    assert page.headers["retry-after"] == "5"

    envelope = client.get("/admin/jobs/count")
    assert envelope.status_code == 503
    assert envelope.json() == {"detail": "postgres_unavailable"}
    assert envelope.headers["retry-after"] == "2"

    api_envelope = client.get("/admin/api/history/stats", headers={"Accept": "text/html"})
    assert api_envelope.status_code == 503
    assert api_envelope.json() == {"detail": "postgres_unavailable"}
    assert api_envelope.headers["retry-after"] == "2"

    progress_envelope = client.get(
        f"/admin/jobs/api/job/{new_uuid()}/state", headers={"Accept": "text/html"}
    )
    assert progress_envelope.status_code == 503
    assert progress_envelope.json() == {"detail": "postgres_unavailable"}
    assert progress_envelope.headers["retry-after"] == "2"

    missing = client.get("/admin/no-such-page", headers={"Accept": "text/html"})
    assert missing.status_code == 404
    assert "TaskQ Admin" in missing.text

    bad_filter = client.get(
        "/admin/jobs", params={"status": "pendng"}, headers={"Accept": "text/html"}
    )
    assert bad_filter.status_code == 400
    assert "TaskQ Admin" in bad_filter.text
    assert "pendng" in bad_filter.text

    not_allowed = client.put("/admin/queues", headers={"Accept": "text/html"})
    assert not_allowed.status_code == 405
    assert not_allowed.headers["content-type"].startswith("text/html")
    assert "handled_by" not in not_allowed.text
    assert "allow" in not_allowed.headers, "RFC 9110 requires an Allow header on 405 responses"
    allowed_methods = {m.strip() for m in not_allowed.headers["allow"].split(",")}
    assert {"GET", "HEAD"} <= allowed_methods

    invalid = client.get("/admin/jobs/not-a-uuid", headers={"Accept": "text/html"})
    assert invalid.status_code == 422
    assert "TaskQ Admin" in invalid.text

    invalid_sse = client.get("/admin/sse/bogus", headers={"Accept": "text/html"})
    assert invalid_sse.status_code == 400
    assert invalid_sse.json() == {"detail": "unknown SSE topic: 'bogus'"}

    outages = _admin_outage_logs(structlog_capture)
    assert len(outages) == 4, f"one log line per failing admin request, saw {len(outages)}"


@pytest.mark.parametrize("base_path", ["/api/admin", "/sse/admin"])
def test_admin_mount_prefix_does_not_turn_html_errors_into_machine_responses(
    base_path: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Route classification starts below the mount, not inside its prefix.

    Embedding below a host's existing ``/api`` or ``/sse`` namespace is a
    valid configuration; those prefix segments do not make every admin page
    a machine endpoint.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    app = FastAPI()
    _mount_admin(app, base_path=base_path, pool=UnreachablePgPool())

    client = TestClient(app, raise_server_exceptions=False)
    response = client.get(f"{base_path}/queues", headers={"Accept": "text/html"})

    assert response.status_code == 503
    assert response.headers["content-type"].startswith("text/html")
    assert "TaskQ Admin" in response.text
    assert response.headers["retry-after"] == "5"

    machine = client.get(f"{base_path}/jobs/count", headers={"Accept": "text/html"})
    assert machine.status_code == 503
    assert machine.json() == {"detail": "postgres_unavailable"}
    assert machine.headers["retry-after"] == "2"


def test_queue_named_sse_keeps_the_html_error_surface(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A valid queue name must not make its detail page an SSE endpoint."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    app = FastAPI()
    _mount_admin(app, pool=UnreachablePgPool())

    response = TestClient(app, raise_server_exceptions=False).get(
        "/admin/queues/sse", headers={"Accept": "text/html"}
    )

    assert response.status_code == 503
    assert response.headers["content-type"].startswith("text/html")
    assert "TaskQ Admin" in response.text
    assert response.headers["retry-after"] == "5"


@pytest.mark.parametrize(
    "register_after_setup", [False, True], ids=["before-setup", "after-setup-and-rebuild"]
)
def test_more_specific_host_handlers_do_not_claim_admin_errors(
    register_after_setup: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Host handlers for subclasses of admin-handled errors stay outside the mount.

    Starlette's MRO lookup otherwise chooses those more specific host handlers
    before the admin's superclass wrappers, replacing the admin's own response.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    def host_http_handler(_request: Request, exc: HTTPException) -> PlainTextResponse:
        return PlainTextResponse("host-fastapi-http", exc.status_code)

    def host_connection_handler(
        _request: Request, _exc: asyncpg.exceptions.ConnectionDoesNotExistError
    ) -> PlainTextResponse:
        return PlainTextResponse("host-specific-connection", _HOST_HANDLED_STATUS)

    app = FastAPI()

    def register_host_handlers() -> None:
        app.add_exception_handler(HTTPException, host_http_handler)
        app.add_exception_handler(
            asyncpg.exceptions.ConnectionDoesNotExistError, host_connection_handler
        )

    if not register_after_setup:
        register_host_handlers()

    @app.get("/host/http")
    async def host_http() -> None:
        raise HTTPException(status_code=418, detail="host")

    @app.get("/host/connection")
    async def host_connection() -> None:
        raise asyncpg.exceptions.ConnectionDoesNotExistError("host")

    _mount_admin(app, pool=UnreachablePgPool())
    if register_after_setup:
        register_host_handlers()
        app.middleware_stack = app.build_middleware_stack()
    client = TestClient(app, raise_server_exceptions=False)

    host_http_response = client.get("/host/http")
    assert (host_http_response.status_code, host_http_response.text) == (418, "host-fastapi-http")
    host_connection_response = client.get("/host/connection")
    assert (host_connection_response.status_code, host_connection_response.text) == (
        _HOST_HANDLED_STATUS,
        "host-specific-connection",
    )

    admin_connection_response = client.get("/admin/jobs/count")
    assert admin_connection_response.status_code == 503
    assert admin_connection_response.json() == {"detail": "postgres_unavailable"}

    admin_progress_response = client.get(f"/admin/jobs/api/job/{new_job_id()}/state")
    assert admin_progress_response.status_code == 503
    assert admin_progress_response.json() == {"detail": "postgres_unavailable"}

    admin_http_response = client.get(
        "/admin/jobs", params={"status": "pendng"}, headers={"Accept": "text/html"}
    )
    assert admin_http_response.status_code == 400
    assert admin_http_response.headers["content-type"].startswith("text/html")
    assert "TaskQ Admin" in admin_http_response.text


def test_repeated_setup_keeps_host_handlers_and_admin_surfaces(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repeated ``setup_admin_state`` calls neither chain wrappers nor lose the
    host's handlers: each host failure is answered once by the host, and the
    admin mount keeps its own surfaces."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    calls: list[str] = []

    def host_os_handler(_request: Request, exc: OSError) -> PlainTextResponse:
        calls.append(type(exc).__name__)
        return PlainTextResponse("host-os", _HOST_HANDLED_STATUS)

    app = FastAPI()
    app.add_exception_handler(OSError, host_os_handler)

    @app.get("/host/failure")
    async def host_failure() -> None:
        raise TimeoutError("host route failed")

    bundle = _mount_admin(app, pool=UnreachablePgPool())
    setup_admin_state(app, bundle)
    rebuilt = create_router(UnreachablePgPool(), base_path="/admin")  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    rebuilt.templates = Environment(
        loader=DictLoader({"error.html": "rebuilt-admin-error"}), autoescape=True
    )
    setup_admin_state(app, rebuilt)
    setup_admin_state(app, rebuilt)

    client = TestClient(app, raise_server_exceptions=False)
    resp = client.get("/host/failure")
    assert resp.status_code == _HOST_HANDLED_STATUS
    assert resp.text == "host-os"
    assert calls == ["TimeoutError"]

    page = client.get("/admin/queues", headers={"Accept": "text/html"})
    assert page.status_code == 503
    assert page.text == "rebuilt-admin-error"

    envelope = client.get("/admin/jobs/count")
    assert envelope.status_code == 503
    assert envelope.json() == {"detail": "postgres_unavailable"}


class _RecordingMiddleware:
    """Pure ASGI middleware that records visited paths on the live instance."""

    def __init__(self, app: Any) -> None:
        self.app = app
        self.seen_paths: list[str] = []

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] == "http":
            self.seen_paths.append(scope["path"])
            scope.setdefault("state", {})["recorded_paths"] = self.seen_paths
        await self.app(scope, receive, send)


def test_repeated_setup_preserves_stateful_host_middleware_while_updating_admin_surfaces(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repeated ``setup_admin_state`` calls update the active admin templates
    and base path in place without reconstructing stateful host middleware
    instances or discarding their accumulated state."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    def host_db_outage_handler(
        _request: Request, _exc: asyncpg.exceptions.PostgresConnectionError
    ) -> PlainTextResponse:
        return PlainTextResponse("host-db-outage", _HOST_HANDLED_STATUS)

    app = FastAPI()
    app.add_middleware(_RecordingMiddleware)
    app.add_exception_handler(asyncpg.exceptions.PostgresConnectionError, host_db_outage_handler)

    @app.get("/host/seen")
    async def host_seen(request: Request) -> dict[str, list[str]]:
        return {"seen": list(request.state.recorded_paths)}

    _mount_admin(app, base_path="/admin", pool=UnreachablePgPool())

    client = TestClient(app, raise_server_exceptions=False)
    first = client.get("/host/seen")
    assert first.status_code == 200
    assert first.json() == {"seen": ["/host/seen"]}

    rebuilt = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        UnreachablePgPool(), base_path="/backoffice"
    )
    rebuilt.templates = Environment(
        loader=DictLoader({"error.html": "rebuilt-admin-error"}), autoescape=True
    )
    setup_admin_state(app, rebuilt)
    app.include_router(rebuilt.router, prefix="/backoffice")

    second = client.get("/host/seen")
    assert second.status_code == 200
    assert second.json() == {"seen": ["/host/seen", "/host/seen"]}, (
        "repeated setup_admin_state rebuilt the middleware stack and discarded "
        "the live host middleware instance's accumulated state"
    )

    moved = client.get("/backoffice/queues", headers={"Accept": "text/html"})
    assert moved.status_code == 503
    assert moved.text == "rebuilt-admin-error"

    released = client.get("/admin/queues", headers={"Accept": "text/html"})
    assert released.status_code == _HOST_HANDLED_STATUS, released.text[:200]
    assert released.text == "host-db-outage"


@pytest.mark.parametrize(
    "rebuild_stack",
    [False, True],
    ids=["without-explicit-rebuild", "with-explicit-rebuild"],
)
def test_host_handler_registered_after_setup_answers_subclass_failures(
    rebuild_stack: bool,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A host ``OSError`` handler registered after ``setup_admin_state`` still
    answers a ``TimeoutError`` raised on a host route (matching the no-admin
    control) and emits zero ``admin-postgres-unavailable`` logs, both with and
    without an explicit middleware stack rebuild."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    def host_os_handler(_request: Request, _exc: OSError) -> PlainTextResponse:
        return PlainTextResponse("host-os", _HOST_HANDLED_STATUS)

    def _build_host(*, mount_admin: bool) -> FastAPI:
        app = FastAPI()

        @app.get("/host/timeout")
        async def host_timeout() -> None:
            raise TimeoutError("host route timed out")

        if mount_admin:
            _mount_admin(app, pool=UnreachablePgPool())
        if rebuild_stack:
            app.middleware_stack = app.build_middleware_stack()
        app.add_exception_handler(OSError, host_os_handler)
        if rebuild_stack:
            app.middleware_stack = app.build_middleware_stack()
        return app

    control = TestClient(_build_host(mount_admin=False), raise_server_exceptions=False)
    control_resp = control.get("/host/timeout")
    assert (control_resp.status_code, control_resp.text) == (_HOST_HANDLED_STATUS, "host-os")

    embedded = TestClient(_build_host(mount_admin=True), raise_server_exceptions=False)
    embedded_resp = embedded.get("/host/timeout")
    assert (embedded_resp.status_code, embedded_resp.text) == (
        control_resp.status_code,
        control_resp.text,
    ), embedded_resp.text[:200]
    assert not _admin_outage_logs(structlog_capture)


def test_host_handler_registered_after_setup_survives_a_later_setup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A host that registers a handler between two ``setup_admin_state`` calls
    keeps it: delegation reaches the current host handler, while the admin
    mount still answers admin requests."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    def host_connection_handler(_request: Request, _exc: ConnectionError) -> PlainTextResponse:
        return PlainTextResponse("host-connection", _HOST_HANDLED_STATUS)

    app = FastAPI()

    @app.get("/host/failure")
    async def host_failure() -> None:
        raise ConnectionError("host route failed")

    bundle = _mount_admin(app, pool=UnreachablePgPool())
    app.add_exception_handler(ConnectionError, host_connection_handler)
    setup_admin_state(app, bundle)

    client = TestClient(app, raise_server_exceptions=False)
    resp = client.get("/host/failure")
    assert resp.status_code == _HOST_HANDLED_STATUS
    assert resp.text == "host-connection"

    envelope = client.get("/admin/jobs/count")
    assert envelope.status_code == 503
    assert envelope.json() == {"detail": "postgres_unavailable"}


def test_setup_reclaims_an_admin_exception_key_the_host_displaced_in_the_live_stack(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A host that overwrites one of the admin's exception keys and rebuilds
    its own middleware stack gets that slot back on the next
    ``setup_admin_state`` call: the admin mount regains its branded surface
    for the router-level errors the app-level wrapper owns, while the host's
    own handler keeps answering host routes."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    def host_404_handler(_request: Request, _exc: StarletteHTTPException) -> PlainTextResponse:
        return PlainTextResponse("host-404", _HOST_HANDLED_STATUS)

    app = FastAPI()

    @app.get("/host/failure")
    async def host_failure() -> None:
        raise StarletteHTTPException(404, "host route missing")

    bundle = _mount_admin(app)
    client = TestClient(app, raise_server_exceptions=False)

    # One served admin request builds app.middleware_stack around the admin's
    # StarletteHTTPException wrapper. The router's own 404 is the error the
    # route-level boundary cannot see, so it is the app-level wrapper's job.
    branded = client.get("/admin/no-such-page", headers={"Accept": "text/html"})
    assert branded.status_code == 404, branded.text[:200]
    assert branded.headers["content-type"].startswith("text/html")

    # The host overwrites the admin's slot and rebuilds the stack itself: the
    # live stack now answers the admin 404 with the host's handler - the
    # displacement the next setup call exists to undo.
    app.add_exception_handler(StarletteHTTPException, host_404_handler)
    app.middleware_stack = app.build_middleware_stack()
    displaced = client.get("/admin/no-such-page", headers={"Accept": "text/html"})
    assert displaced.status_code == _HOST_HANDLED_STATUS, displaced.text[:200]
    assert displaced.text == "host-404"

    setup_admin_state(app, bundle)

    reclaimed = client.get("/admin/no-such-page", headers={"Accept": "text/html"})
    assert reclaimed.status_code == 404, reclaimed.text[:200]
    assert reclaimed.headers["content-type"].startswith("text/html"), (
        "the reclaim must rebuild the live stack: leaving the served snapshot "
        "on the host's handler routes /admin/* 404s there until restart"
    )

    host_side = client.get("/host/failure")
    assert host_side.status_code == _HOST_HANDLED_STATUS
    assert host_side.text == "host-404"


def test_a_new_bundle_moves_the_admin_mount_and_returns_the_old_prefix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A second bundle's base path becomes the active admin mount: the new
    prefix renders the admin surfaces and the old one is the host's again."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    def host_db_outage_handler(
        _request: Request, _exc: asyncpg.exceptions.PostgresConnectionError
    ) -> PlainTextResponse:
        return PlainTextResponse("host-db-outage", _HOST_HANDLED_STATUS)

    app = FastAPI()
    app.add_exception_handler(asyncpg.exceptions.PostgresConnectionError, host_db_outage_handler)
    _mount_admin(app, base_path="/admin", pool=UnreachablePgPool())
    _mount_admin(app, base_path="/backoffice", pool=UnreachablePgPool())

    client = TestClient(app, raise_server_exceptions=False)

    moved = client.get("/backoffice/jobs/count")
    assert moved.status_code == 503
    assert moved.json() == {"detail": "postgres_unavailable"}

    released = client.get("/admin/queues", headers={"Accept": "text/html"})
    assert released.status_code == _HOST_HANDLED_STATUS, released.text[:200]
    assert released.text == "host-db-outage"


def test_host_delegation_survives_the_server_boot_order(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Under a server's boot order (lifespan scope first, lifespan body after)
    the installed handlers still delegate outside the mount and render inside
    it - including across a repeated ``setup_admin_state`` call - while
    requests run against the live lifespan, not a torn-down one."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    app = FastAPI()

    def host_os_handler(_request: Request, _exc: OSError) -> PlainTextResponse:
        return PlainTextResponse("host-os", _HOST_HANDLED_STATUS)

    app.add_exception_handler(OSError, host_os_handler)

    @app.get("/host/failure")
    async def host_failure() -> None:
        raise TimeoutError("host route failed")

    @app.get("/host/lifespan-state")
    async def host_lifespan_state(request: Request) -> dict[str, str]:
        return {"pool": request.app.state.lifespan_pool}

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncGenerator[None]:
        application.state.lifespan_pool = "open"
        try:
            assert application.middleware_stack is not None, (
                "the boot-order tripwire: the lifespan scope must reach "
                "app.__call__ before this body runs, so the stack is built "
                "before setup_admin_state registers anything"
            )
            bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
                UnreachablePgPool(), base_path="/admin"
            )
            setup_admin_state(application, bundle)
            application.include_router(bundle.router, prefix="/admin")
            setup_admin_state(application, bundle)
            yield
        finally:
            application.state.lifespan_pool = "closed"

    app.router.lifespan_context = lifespan

    with TestClient(app, raise_server_exceptions=False) as client:
        state_resp = client.get("/host/lifespan-state")
        assert state_resp.status_code == 200
        assert state_resp.json() == {"pool": "open"}, (
            "requests must execute while the lifespan is still live, not after shutdown"
        )

        resp = client.get("/host/failure")
        assert resp.status_code == _HOST_HANDLED_STATUS, resp.text[:200]
        assert resp.text == "host-os"

        envelope = client.get("/admin/jobs/count")
        assert envelope.status_code == 503
        assert envelope.json() == {"detail": "postgres_unavailable"}

        assert len(_admin_outage_logs(structlog_capture)) == 1, (
            "only the admin request may log an outage, and only once"
        )

    assert app.state.lifespan_pool == "closed", (
        "the lifespan must run its teardown when the client context exits"
    )


# ── Error surfaces on the auth boundary ──────────────────────────────────
#
# A bodiless status (a redirect, ``204``, ``304``) is already a complete
# response, and who asked decides how much chrome a rendered refusal carries: a
# caller that never got through authentication is shown the portal's brand and
# styling, and nothing that would send it back into the mount that just refused
# it, while an authenticated caller (or a deployment mounted without auth at
# all) keeps the full chrome. The answer to "did authentication complete?" is
# ``request.state._taskq_auth_passed``, set by the router-level principal
# dependency - never inferred from the principal or the refusal's detail.


async def _handed_to_login(_request: Request) -> None:
    """An embedded host's auth dependency redirecting a browser to its login route."""
    raise HTTPException(
        status_code=302,
        headers={"Location": "/login?next=%2Fadmin%2Fqueues", "Cache-Control": "no-store"},
    )


async def _unauthorized_with_a_live_session(_request: Request) -> None:
    """An SSO-style dependency that arms its logout token, then refuses.

    A real SSO dependency arms the logout token before it decides. Arming it
    here is what keeps the "no sign-out control" assertion honest: without
    minimal chrome an armed token renders the form.
    """
    _sso_session._sso_logout_token.set("session-bound-logout-token")
    raise HTTPException(
        status_code=401,
        detail="invalid admin token",
        headers={
            "cache-control": "public, max-age=3600",
            "WWW-Authenticate": 'Bearer realm="admin"',
        },
    )


async def _forbidden_with_a_live_session(_request: Request) -> None:
    _sso_session._sso_logout_token.set("session-bound-logout-token")
    raise HTTPException(
        status_code=403,
        detail="not authorized",
        headers={"Cache-Control": "private, max-age=60"},
    )


async def _authenticated_with_a_live_session(_request: Request) -> str:
    _sso_session._sso_logout_token.set("session-bound-logout-token")
    return "operator@example.com"


async def _authenticated_without_a_principal(_request: Request) -> None:
    """An out-of-band authenticator has no principal object to return."""
    _sso_session._sso_logout_token.set("session-bound-logout-token")


async def _unauthorized_with_a_cookie(_request: Request) -> None:
    """A dependency that starts a pre-login session and names its own login
    page on the refusal it raises (the host before it configured ``login_url``)."""
    raise HTTPException(
        status_code=401,
        detail="invalid admin token",
        headers={
            "Set-Cookie": "taskq_pre_login=1; Path=/",
            "Location": "/host-login",
            "Cache-Control": "private",
        },
    )


async def _unauthorized_with_an_htmx_redirect(_request: Request) -> None:
    """A dependency with its own htmx hand-off before the mount configured one."""
    raise HTTPException(
        status_code=401,
        detail="invalid admin token",
        headers={"hx-redirect": "/session-expired"},
    )


def _client_authenticated_by(
    auth_dependency: Any, monkeypatch: pytest.MonkeyPatch, **router_options: Any
) -> TestClient:
    """An admin app whose mount authenticates through *auth_dependency*."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(
        _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        auth_dependency=auth_dependency,
        **router_options,
    )
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    return TestClient(app, follow_redirects=False)


def _assert_branded_minimal_chrome(html: str) -> None:
    """The refusal still reads as the portal, without the authenticated chrome."""
    assert "/static/admin.css" in html, "a minimal page still needs the portal's stylesheet"
    assert "/static/chrome.js" in html, "the theme boot is not authenticated chrome"
    assert "data-theme-toggle" in html, "the dark-mode toggle stays available"
    assert "<nav" not in html, "the admin navigation leads only to pages that refuse this caller"
    assert 'href="/"' not in html, "the brand must not link back into a refusing mount"
    assert "Sign out" not in html, "a signed-out caller has no session to end"
    assert "Back to Queues" not in html, "the dead-end CTA is hidden along with the nav"


def _assert_full_admin_chrome(html: str) -> None:
    assert "<nav" in html
    assert '<a href="/"' in html
    assert "Back to Queues" in html


def _caller_headers_for(status: int) -> dict[str, str]:
    """The headers a caller of *status* attached, all of which must survive."""
    headers = {"Cache-Control": "public, max-age=3600"}
    if 300 <= status < 400:
        headers["Location"] = "/admin/sso/login?next=%2Fadmin%2Fqueues"
    if status == 304:
        headers["ETag"] = '"asset-v1"'
    return headers


@pytest.mark.parametrize("status", [301, 302, 303, 307, 308, 204, 304])
def test_a_bodiless_status_inside_the_mount_passes_through_unrendered(
    status: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A redirect, a ``204`` or a ``304`` raised inside the mount is the whole
    answer: the caller's status and headers reach the browser untouched, and no
    HTML refusal is painted over them.

    A host route's own redirect (and a host auth dependency's SSO hand-off, the
    case below) are the real producers; an HTML body here makes a redirect
    unfollowable and discards the validators and cache policy a ``304`` exists
    to carry.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    caller_headers = _caller_headers_for(status)
    bundle = create_router(_StubPool())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.

    @bundle.router.get("/bodiless")
    def bodiless() -> None:  # pyright: ignore[reportUnusedFunction]  # Why: registered through the FastAPI decorator, which pyright cannot see.
        raise HTTPException(status_code=status, headers=caller_headers)

    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)

    response = TestClient(app, follow_redirects=False).get(
        "/bodiless", headers={"Accept": "text/html"}
    )

    assert response.status_code == status
    assert response.content == b"", "a bodiless status must carry no rendered body"
    assert "content-type" not in response.headers, "an empty response announces no media type"
    assert "Request refused" not in response.text
    assert "set-cookie" not in response.headers, "a bodiless response renders no form to protect"
    for name, value in caller_headers.items():
        assert response.headers[name] == value, f"{name} must reach the caller unmodified"


def test_an_auth_dependency_redirect_keeps_its_location(monkeypatch: pytest.MonkeyPatch) -> None:
    """The redirect an unauthenticated browser navigation most often meets is
    its host's auth dependency handing it to the login route."""
    response = _client_authenticated_by(_handed_to_login, monkeypatch).get(
        "/queues", headers={"Accept": "text/html"}
    )

    assert response.status_code == 302
    assert response.headers["location"] == "/login?next=%2Fadmin%2Fqueues"
    assert response.headers["cache-control"] == "no-store"
    assert response.content == b""
    assert "set-cookie" not in response.headers


def test_a_pre_auth_401_renders_branded_minimal_chrome(monkeypatch: pytest.MonkeyPatch) -> None:
    """The caller who never authenticated sees the portal, not its admin."""
    response = _client_authenticated_by(_unauthorized_with_a_live_session, monkeypatch).get(
        "/queues", headers={"Accept": "text/html"}
    )

    assert response.status_code == 401
    assert response.headers["content-type"].startswith("text/html")
    assert response.headers["cache-control"] == "no-store"
    assert '<meta http-equiv="refresh"' not in response.text, (
        "a refusal must not reload itself every poll interval"
    )
    _assert_branded_minimal_chrome(response.text)


def test_a_pre_auth_403_renders_branded_minimal_chrome(monkeypatch: pytest.MonkeyPatch) -> None:
    response = _client_authenticated_by(_forbidden_with_a_live_session, monkeypatch).get(
        "/queues", headers={"Accept": "text/html"}
    )

    assert response.status_code == 403
    assert response.headers["cache-control"] == "no-store"
    assert '<meta http-equiv="refresh"' not in response.text
    _assert_branded_minimal_chrome(response.text)


def test_a_machine_401_and_pre_auth_403_are_uncacheable(monkeypatch: pytest.MonkeyPatch) -> None:
    """The machine envelope carries the same cache refusal as the page: a shared
    cache that stored it would replay "sign in" to a signed-in caller."""
    unauthorized = _client_authenticated_by(_unauthorized_with_a_live_session, monkeypatch).get(
        "/jobs/count"
    )
    forbidden = _client_authenticated_by(_forbidden_with_a_live_session, monkeypatch).get("/queues")

    assert (unauthorized.status_code, forbidden.status_code) == (401, 403)
    assert unauthorized.json() == {"detail": "invalid admin token"}
    assert forbidden.json() == {"detail": "not authorized"}
    assert unauthorized.headers.get_list("cache-control") == ["no-store"]
    assert forbidden.headers.get_list("cache-control") == ["no-store"]
    assert unauthorized.headers["www-authenticate"] == 'Bearer realm="admin"'


@pytest.mark.parametrize(
    ("method", "path"),
    [("get", "/no-such-page"), ("put", "/queues")],
    ids=["router-404", "router-405"],
)
def test_a_router_refusal_before_auth_renders_branded_minimal_chrome(
    method: str, path: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The router's own 404/405 run no auth dependency at all - no route matched -
    so the page cannot know who is asking and errs to minimal chrome. A refusal
    raised *inside* a matched route is answered after authentication and keeps
    the full chrome (the case below)."""
    client = _client_authenticated_by(_authenticated_with_a_live_session, monkeypatch)

    response = client.request(method.upper(), path, headers={"Accept": "text/html"})

    assert response.status_code in (404, 405)
    assert '<meta http-equiv="refresh"' not in response.text
    _assert_branded_minimal_chrome(response.text)


def test_a_post_auth_refusal_keeps_the_full_admin_chrome(monkeypatch: pytest.MonkeyPatch) -> None:
    """An authenticated caller keeps the chrome: every link in it works for them,
    and their refusal is revalidated rather than forbidden from being cached."""
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "false")
    client = _client_authenticated_by(_authenticated_with_a_live_session, monkeypatch)

    response = client.post("/queues/default/pause", headers={"Accept": "text/html"})

    assert response.status_code == 403
    assert "Actions are disabled" in response.text, "the actionable detail still renders"
    assert "Sign out" in response.text, "an authenticated caller can still end their session"
    assert response.headers["cache-control"] == "no-cache", (
        "no-store belongs to a caller whose identity is in question"
    )
    assert '<meta http-equiv="refresh"' not in response.text
    _assert_full_admin_chrome(response.text)


def test_a_successful_auth_without_a_principal_keeps_full_chrome_on_401(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Completing auth, not returning a principal object, selects full chrome.

    The route can still require re-authentication for one operation. That
    post-auth ``401`` stays uncacheable without being mistaken for an
    anonymous refusal merely because the host auth dependency returns ``None``.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        _StubPool(), auth_dependency=_authenticated_without_a_principal
    )

    @bundle.router.get("/reauthenticate")
    def reauthenticate() -> None:  # pyright: ignore[reportUnusedFunction]  # Why: registered through the FastAPI decorator.
        raise HTTPException(status_code=401, detail="reauthentication required")

    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)

    response = TestClient(app).get("/reauthenticate", headers={"Accept": "text/html"})

    assert response.status_code == 401
    assert response.headers["cache-control"] == "no-store"
    assert "Sign out" in response.text
    assert '<meta http-equiv="refresh"' not in response.text
    _assert_full_admin_chrome(response.text)


def test_a_refusal_raised_inside_an_authenticated_route_keeps_the_full_chrome(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A missing dead letter or an unparseable job id is refused from inside the
    route, after the auth dependency has run, so the caller keeps the chrome
    every link in it actually works for."""
    client = _client_authenticated_by(_authenticated_with_a_live_session, monkeypatch)

    missing = client.get(
        "/dead-letters/00000000-0000-0000-0000-0000000000ff", headers={"Accept": "text/html"}
    )
    unparseable = client.get("/jobs/not-a-uuid", headers={"Accept": "text/html"})

    assert (missing.status_code, unparseable.status_code) == (404, 422)
    for response in (missing, unparseable):
        assert '<meta http-equiv="refresh"' not in response.text
        _assert_full_admin_chrome(response.text)


def test_a_mount_without_auth_dependency_keeps_the_full_admin_chrome(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A deployment that authenticates nobody never renders a "pre-auth" page:
    the sentinel is about authentication having completed, not about a principal."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(_StubPool())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)

    response = TestClient(app).get("/no-such-page", headers={"Accept": "text/html"})

    assert response.status_code == 404
    _assert_full_admin_chrome(response.text)


# ── Embedded-host auth rerouting ────────────────────────────────────────
#
# A host that embeds the admin UI owns the login route and the home page, so
# a refusal offers those two destinations instead of the mount that just
# refused the caller. What the caller's own page is, the mount knows: it is
# derived from the ASGI scope, never from a caller-supplied header, and it
# rides to the login route as one query parameter.


def _location_query(response: httpx.Response) -> dict[str, list[str]]:
    """The query parameters of a redirect's ``Location``, as the browser parses them."""
    return parse_qs(urlsplit(response.headers["location"]).query, keep_blank_values=True)


@pytest.mark.parametrize("method", ["GET", "HEAD"])
def test_a_pre_auth_401_navigation_hands_the_caller_to_the_host_login(
    method: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A browser navigation refused before authentication is redirected to the
    host's login route, carrying the page it asked for."""
    response = _client_authenticated_by(
        _unauthorized_with_a_live_session,
        monkeypatch,
        login_url="/login",
        home_url="/home",
    ).request(method, "/queues?status=failed", headers={"Accept": "text/html"})

    assert response.status_code == 302
    assert response.content == b""
    location = urlsplit(response.headers["location"])
    assert location.path == "/login"
    assert parse_qs(location.query) == {"next": ["/queues?status=failed"]}
    assert response.headers["cache-control"] == "no-store"
    assert response.headers["www-authenticate"] == 'Bearer realm="admin"', (
        "a safe caller header survives the hand-off"
    )


def test_the_login_hand_off_keeps_the_cookie_and_never_duplicates_the_location(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The refusal's own ``Location`` loses to the mount's validated target, its
    pre-login cookie survives, and its cache policy becomes ``no-store``."""
    response = _client_authenticated_by(
        _unauthorized_with_a_cookie, monkeypatch, login_url="/login"
    ).get("/queues", headers={"Accept": "text/html"})

    assert response.status_code == 302
    assert response.headers.get_list("location") == ["/login?next=%2Fqueues"], (
        "exactly one Location, and it is the mount's"
    )
    assert response.headers["set-cookie"] == "taskq_pre_login=1; Path=/"
    assert response.headers.get_list("cache-control") == ["no-store"]


def test_the_return_path_comes_from_the_request_not_from_headers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``Host``, ``Referer``, ``X-Forwarded-Host`` and ``HX-Current-URL`` are
    caller-supplied: trusting one would let a request aim the login route's
    return-to at another origin."""
    response = _client_authenticated_by(
        _unauthorized_with_a_live_session, monkeypatch, login_url="/login"
    ).get(
        "/queues?status=failed",
        headers={
            "Accept": "text/html",
            "Host": "evil.example",
            "Referer": "https://evil.example/queues?status=failed",
            "X-Forwarded-Host": "evil.example",
            "HX-Current-URL": "https://evil.example/queues?status=failed",
        },
    )

    assert response.status_code == 302
    assert _location_query(response) == {"next": ["/queues?status=failed"]}


@pytest.mark.parametrize(
    "request_path",
    ["/admin/queues", "/edge/admin/queues"],
    ids=["root-only-in-scope", "root-already-in-url"],
)
def test_the_return_path_keeps_the_asgi_root_path(
    request_path: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A host mounted behind ``root_path`` serves pages the browser addresses
    one prefix higher; the login route must return the caller there. Both ASGI
    scope shapes must reach the admin error boundary, not only build the right
    target when its helper is called directly."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        _StubPool(),
        auth_dependency=_unauthorized_with_a_live_session,
        base_path="/admin",
        login_url="/login",
    )
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    client = TestClient(app, root_path="/edge", follow_redirects=False)

    response = client.get(request_path, headers={"Accept": "text/html"})

    assert response.status_code == 302
    assert _location_query(response) == {"next": ["/edge/admin/queues"]}

    machine = client.get(
        request_path.replace("/queues", "/jobs/count"), headers={"Accept": "text/html"}
    )
    assert machine.status_code == 401
    assert machine.json() == {"detail": "invalid admin token"}
    assert "location" not in machine.headers


def test_the_return_path_does_not_double_a_root_path_already_in_the_url() -> None:
    """ASGI servers differ on whether the request path already carries
    ``root_path``; either scope shape describes the same browser URL."""
    redirects = AuthRedirects.validated(
        login_url="/login", login_next_param="next", home_url=None, base_path="/admin"
    )
    request = Request(
        {
            "type": "http",
            "method": "GET",
            "path": "/edge/admin/queues",
            "root_path": "/edge",
            "headers": [],
            "query_string": b"",
        }
    )

    target = redirects.sign_in_target(request)

    assert target is not None
    assert parse_qs(urlsplit(target).query) == {"next": ["/edge/admin/queues"]}


def test_a_root_path_match_respects_the_path_segment_boundary() -> None:
    """A sibling path that merely starts with the root's characters has not
    already incorporated that root, so the external path still needs it."""
    redirects = AuthRedirects.validated(
        login_url="/login", login_next_param="next", home_url=None, base_path="/admin"
    )
    request = Request(
        {
            "type": "http",
            "method": "GET",
            "path": "/edgeology/admin/queues",
            "root_path": "/edge",
            "headers": [],
            "query_string": b"",
        }
    )

    target = redirects.sign_in_target(request)

    assert target is not None
    assert parse_qs(urlsplit(target).query) == {"next": ["/edge/edgeology/admin/queues"]}


def test_the_return_param_name_is_configurable_and_can_be_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A login endpoint that reads another parameter name gets that name, and
    ``None`` means it accepts no return-to at all."""
    renamed = _client_authenticated_by(
        _unauthorized_with_a_live_session,
        monkeypatch,
        login_url="/login",
        login_next_param="redirect_to",
    ).get("/queues", headers={"Accept": "text/html"})
    disabled = _client_authenticated_by(
        _unauthorized_with_a_live_session,
        monkeypatch,
        login_url="/login",
        login_next_param=None,
    ).get("/queues", headers={"Accept": "text/html"})

    assert _location_query(renamed) == {"redirect_to": ["/queues"]}
    assert disabled.headers["location"] == "/login"


def test_the_login_hand_off_preserves_an_existing_non_colliding_query(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A host login route's own query parameters survive alongside the
    caller's return path."""
    response = _client_authenticated_by(
        _unauthorized_with_a_live_session,
        monkeypatch,
        login_url="/login?tenant=acme",
    ).get("/queues", headers={"Accept": "text/html"})

    assert response.status_code == 302
    assert _location_query(response) == {"tenant": ["acme"], "next": ["/queues"]}


@pytest.mark.parametrize(
    ("query_payload_length", "keeps_return_path"),
    [(2038, True), (2039, False)],
    ids=["exactly-2048", "2049-drops-return-path"],
)
def test_the_return_path_length_bound_is_inclusive(
    query_payload_length: int, keeps_return_path: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A 2048-character path and query is preserved; one character more is
    dropped rather than handed to the login endpoint."""
    query = "q=" + "a" * query_payload_length

    response = _client_authenticated_by(
        _unauthorized_with_a_live_session, monkeypatch, login_url="/login"
    ).get(f"/queues?{query}", headers={"Accept": "text/html"})

    assert response.status_code == 302
    if keeps_return_path:
        assert _location_query(response) == {"next": [f"/queues?{query}"]}
    else:
        assert response.headers["location"] == "/login"


@pytest.mark.parametrize("login_url", ["/admin/login", "/%61dmin/login"])
def test_a_login_url_on_the_requested_path_does_not_redirect_to_itself(
    login_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A host that mounts its login route under the admin prefix and refuses it
    there (an expired session) would be redirected to the very path it is on:
    the guard answers with the refusal page instead, including when the
    configured path percent-encodes characters the server decodes."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        _StubPool(),
        auth_dependency=_unauthorized_with_a_live_session,
        base_path="/admin",
        login_url=login_url,
    )
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")

    @app.get("/admin/login")
    def host_login() -> None:  # pyright: ignore[reportUnusedFunction]  # Why: registered through the FastAPI decorator, which pyright cannot see.
        raise HTTPException(status_code=401, detail="session required")

    response = TestClient(app, follow_redirects=False).get(
        "/admin/login", headers={"Accept": "text/html"}
    )

    assert response.status_code == 401
    assert "location" not in response.headers
    assert 'href="/admin/login' not in response.text, (
        "the page must not offer the route that refused it"
    )
    _assert_branded_minimal_chrome(response.text)


def test_a_trailing_slash_makes_the_login_target_a_different_path() -> None:
    """Dot-segment normalization must not conflate distinct host routes."""
    redirects = AuthRedirects.validated(
        login_url="/admin/login/", login_next_param="next", home_url=None, base_path="/admin"
    )
    request = Request(
        {
            "type": "http",
            "method": "GET",
            "path": "/admin/login",
            "root_path": "",
            "headers": [],
            "query_string": b"",
        }
    )

    assert redirects.sign_in_target(request) == "/admin/login/?next=%2Fadmin%2Flogin"


def test_a_pre_auth_401_navigation_without_a_login_url_offers_the_host_home(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no login route to hand off to, the refusal page is the answer - and
    the host's home page is the caller's one way out of it."""
    response = _client_authenticated_by(
        _unauthorized_with_a_live_session, monkeypatch, home_url="/home"
    ).get("/queues", headers={"Accept": "text/html"})

    assert response.status_code == 401
    assert "location" not in response.headers
    assert response.headers["cache-control"] == "no-store"
    assert "Sign in required" in response.text
    assert 'href="/home"' in response.text
    _assert_branded_minimal_chrome(response.text)


def test_an_htmx_poll_is_answered_with_a_full_page_redirect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """htmx sends no ``Accept: text/html``; without ``HX-Redirect`` it would
    swap a login page into the table it was polling."""
    response = _client_authenticated_by(
        _unauthorized_with_a_live_session, monkeypatch, login_url="/login"
    ).get("/queues?tab=live", headers={"HX-Request": "true"})

    assert response.status_code == 401
    assert response.headers["hx-redirect"] == "/login?next=%2Fqueues%3Ftab%3Dlive"
    assert response.headers["cache-control"] == "no-store"
    assert response.content == b"", "the navigation carries no body to swap"


def test_the_htmx_hand_off_replaces_a_caller_redirect_without_duplicating_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Header names are case-insensitive: the mount's validated target must be
    the only HX-Redirect even when the refusal used a different spelling."""
    response = _client_authenticated_by(
        _unauthorized_with_an_htmx_redirect, monkeypatch, login_url="/login"
    ).get("/queues", headers={"HX-Request": "true"})

    assert response.status_code == 401
    assert response.headers.get_list("hx-redirect") == ["/login?next=%2Fqueues"]


def test_the_htmx_hand_off_percent_encodes_a_non_ascii_login_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A valid internationalized path must not turn the refusal into a 500:
    ASGI response headers are Latin-1, so the target travels as a URL."""
    response = _client_authenticated_by(
        _unauthorized_with_a_live_session, monkeypatch, login_url="/登录"
    ).get("/queues", headers={"HX-Request": "true"})

    assert response.status_code == 401
    assert response.headers["hx-redirect"] == "/%E7%99%BB%E5%BD%95?next=%2Fqueues"


def test_an_htmx_poll_of_a_machine_route_stays_json(monkeypatch: pytest.MonkeyPatch) -> None:
    """The header's live-count poll has no page to navigate to; a scripted
    caller keeps the machine envelope even when it looks like htmx."""
    response = _client_authenticated_by(
        _unauthorized_with_a_live_session, monkeypatch, login_url="/login"
    ).get("/jobs/count", headers={"HX-Request": "true"})

    assert response.status_code == 401
    assert "hx-redirect" not in response.headers
    assert response.json() == {"detail": "invalid admin token"}


def test_a_pre_auth_401_mutation_renders_the_sign_in_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Replaying a POST through an IdP redirect loses the operation, so a
    mutating request keeps its page and links to the login route instead."""
    response = _client_authenticated_by(
        _unauthorized_with_a_live_session,
        monkeypatch,
        login_url="/login",
        home_url="/home",
    ).post("/queues/default/pause", headers={"Accept": "text/html"})

    assert response.status_code == 401
    assert "location" not in response.headers
    assert response.headers["cache-control"] == "no-store"
    assert "Sign in required" in response.text
    assert 'href="/login?next=%2Fqueues%2Fdefault%2Fpause"' in response.text
    assert 'href="/home"' in response.text, "the host home page is the second way out"
    assert "Return to home" in response.text
    _assert_branded_minimal_chrome(response.text)


def test_a_pre_auth_403_offers_the_host_home_page_and_never_the_login(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A caller who authenticated but is not allowed is told so: sending them
    back through the IdP logs them in again and returns the same refusal."""
    client = _client_authenticated_by(
        _forbidden_with_a_live_session, monkeypatch, login_url="/login", home_url="/home"
    )

    response = client.get("/queues", headers={"Accept": "text/html"})

    assert response.status_code == 403
    assert "location" not in response.headers, "a 403 must never hand the caller to the login route"
    assert response.headers["cache-control"] == "no-store"
    assert "Access denied" in response.text
    assert "Return to home" in response.text
    assert 'href="/home"' in response.text
    assert "Sign in" not in response.text
    _assert_branded_minimal_chrome(response.text)


@pytest.mark.parametrize("home_url", ["/queues", "/%71ueues"])
def test_a_self_targeting_home_url_is_not_offered_as_a_way_out(
    home_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A host that nominates the refused page itself as home would loop; the
    page offers no home CTA rather than one that shrugs and stays put."""
    response = _client_authenticated_by(
        _forbidden_with_a_live_session, monkeypatch, home_url=home_url
    ).get("/queues", headers={"Accept": "text/html"})

    assert response.status_code == 403
    assert "Return to home" not in response.text


@pytest.mark.parametrize("status", [401, 403])
def test_a_post_auth_refusal_never_hands_an_authenticated_caller_to_the_login(
    status: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Authentication completed, so the escape hatch is closed: the refusal is
    answered with the chrome every link on it actually works for."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        _StubPool(),
        auth_dependency=_authenticated_with_a_live_session,
        login_url="/login",
        home_url="/home",
    )

    @bundle.router.get("/refused")
    def refused() -> None:  # pyright: ignore[reportUnusedFunction]  # Why: registered through the FastAPI decorator, which pyright cannot see.
        raise HTTPException(status_code=status, detail="refused after auth")

    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)

    response = TestClient(app, follow_redirects=False).get(
        "/refused", headers={"Accept": "text/html"}
    )

    assert response.status_code == status
    assert "location" not in response.headers
    assert 'href="/login' not in response.text, "the escape hatch is closed after auth"
    assert 'href="/home"' not in response.text
    _assert_full_admin_chrome(response.text)


def test_a_machine_401_ignores_the_configured_login_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A script's refusal stays machine-readable: no redirect, no htmx header."""
    response = _client_authenticated_by(
        _unauthorized_with_a_live_session, monkeypatch, login_url="/login"
    ).get("/queues", headers={"Accept": "application/json"})

    assert response.status_code == 401
    assert "location" not in response.headers
    assert "hx-redirect" not in response.headers
    assert response.json() == {"detail": "invalid admin token"}


# ── The assembled embedded host, one browser end to end ──────────────────
#
# The sections above prove each seam in isolation. This one boots the whole
# embedding through the production entry points - host routes and handlers,
# ``create_router`` → ``setup_admin_state`` → ``include_router`` →
# ``teardown_admin_state`` - and walks one browser through every seam in
# order: the anonymous hand-off, the refusal page and the static assets it
# loads, the signed-in operator's shared combobox under a strict host CSP,
# and the mid-session expiry an ``admin.js`` poll meets.


@dataclass
class _AssembledHost:
    """The pieces of one assembled embedded host a leg of the journey needs."""

    app: FastAPI
    #: The host's own handler table, captured before the admin's installation
    #: displaced its slots — the state ``teardown_admin_state`` must restore.
    host_handlers: dict[type[Exception], Any]


class _HostAuthDependency:
    """The embedded host's own ``auth_dependency``, at every verdict a real
    session passes through: allow the operator in, refuse an identity the host
    will not authorize, or answer ``401`` because the session died. The
    journey flips the verdict between requests the way the wall clock and the
    group directory flip a real one, and counts its runs so a leg can prove a
    surface never reached it. An anonymous navigation and an expired session
    share the one ``deny`` answer: the mount's dispatch, not the reason,
    decides what the caller sees next.
    """

    def __init__(self) -> None:
        self.verdict = "deny"
        self.calls = 0

    async def __call__(self, request: Request) -> str:
        self.calls += 1
        if self.verdict == "deny":
            raise HTTPException(status_code=401, detail="session expired")
        if self.verdict == "forbid":
            raise HTTPException(status_code=403, detail="not authorized")
        return "operator@example.com"


class _CountingCheckoutsPool(_StubPool):
    """A pool that counts checkouts, so a leg can prove a surface never queries."""

    def __init__(self) -> None:
        super().__init__()
        self.checkouts = 0

    def acquire(self, *, timeout: float | None = None) -> StubAcquireContext:
        self.checkouts += 1
        return super().acquire(timeout=timeout)


def _assembled_embedded_host(
    auth: _HostAuthDependency,
    pool: _StubPool,
) -> _AssembledHost:
    """A real host FastAPI app with the admin mounted the way the docs embed it.

    Host routes (a login page, a home page) and a host exception handler live
    beside the mount; the admin bundle is built through ``create_router``,
    published through ``setup_admin_state``, and included at ``/admin`` — the
    same three production entry points the admin UI guide documents. No helper
    below reaches past them.
    """
    app = FastAPI()

    def host_http_handler(_request: Request, _exc: StarletteHTTPException) -> PlainTextResponse:
        return PlainTextResponse("the host's own answer", status_code=418)

    app.add_exception_handler(StarletteHTTPException, host_http_handler)
    host_handlers = dict(app.exception_handlers)

    @app.get("/login")
    async def host_login() -> HTMLResponse:  # pyright: ignore[reportUnusedFunction]  # Why: registered through the FastAPI decorator, which pyright cannot see.
        return HTMLResponse("<html><body><form>sign in</form></body></html>")

    @app.get("/home")
    async def host_home() -> HTMLResponse:  # pyright: ignore[reportUnusedFunction]  # Why: registered through the FastAPI decorator, which pyright cannot see.
        return HTMLResponse("<html><body>the host's home page</body></html>")

    @app.get("/host/teapot")
    async def host_teapot() -> None:  # pyright: ignore[reportUnusedFunction]  # Why: registered through the FastAPI decorator, which pyright cannot see.
        raise StarletteHTTPException(status_code=418, detail="teapot")

    bundle = create_router(
        pool,  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        auth_dependency=auth,
        base_path="/admin",
        login_url="/login",
        login_next_param="next",
        home_url="/home",
    )
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    return _AssembledHost(app=app, host_handlers=host_handlers)


def _mounted_page_csp_violations(path: str, page: httpx.Response) -> list[str]:
    """Every way one mounted page breaks the host's ``script-src 'self'``.

    ``test_security_headers`` owns the full per-page audit at the unprefixed
    mount; this judges the same parsed shapes at the assembled host's prefix,
    where every script must come from the mount's own ``/admin/static``
    directory and the host's policy must ride the response beside TaskQ's
    framing policy.
    """
    policies = page.headers.get_list("content-security-policy")
    problems: list[str] = []
    if policies.count("script-src 'self'") != 1:
        problems.append(f"{path}: the host script-src policy is missing or duplicated: {policies}")
    if "frame-ancestors 'none'" not in policies:
        problems.append(
            f"{path}: the admin's framing policy did not survive the host's: {policies}"
        )
    audit = _CspResponseAudit()
    audit.feed(page.text)
    audit.close()
    problems += [
        f"{path}: inline event handler {name}= on <{tag}>" for tag, name in audit.inline_handlers
    ]
    problems += [
        f"{path}: javascript: URL in {name}= on <{tag}>" for tag, name, _ in audit.javascript_urls
    ]
    for script in audit.scripts:
        src = script["src"]
        if src is None:
            if script["type"] != "application/json":
                problems.append(
                    f"{path}: inline executable <script type={script['type'] or ''}>, "
                    "which a strict host policy blocks"
                )
            continue
        if not src.startswith("/admin/static/"):
            problems.append(f"{path}: {src!r} is not a mount-relative /admin/static asset")
    return problems


def test_one_browser_through_the_assembled_host_end_to_end() -> None:
    """One browser's whole journey through one mounted FastAPI host.

    An anonymous navigation to the history page is handed to the host's login
    route carrying the page it asked for and nothing it can replay; the
    unauthorized caller's refusal renders minimal chrome whose own stylesheet
    and script links answer without an auth call or a database checkout; a
    signed-in operator filters through the shared strict-CSP status combobox;
    and when the session expires underneath a poll of the jobs page, the poll
    navigates the whole browser to the login route — while the host's own
    routes and handlers outside the mount are never touched.
    """
    auth = _HostAuthDependency()
    pool = _CountingCheckoutsPool()
    host = _assembled_embedded_host(auth, pool)
    client = TestClient(_AppendHostCsp(host.app), follow_redirects=False)

    # An anonymous navigation: the login hand-off.
    anonymous = client.get("/admin/history?status=failed", headers={"Accept": "text/html"})
    assert anonymous.status_code == 302
    location = urlsplit(anonymous.headers["location"])
    assert (location.path, parse_qs(location.query)) == (
        "/login",
        {"next": ["/admin/history?status=failed"]},
    )
    assert anonymous.headers["cache-control"] == "no-store"
    assert anonymous.content == b"", "a redirect needs no body"
    assert not any(
        line.startswith("taskq_csrf_token=") for line in anonymous.headers.get_list("set-cookie")
    ), "a redirect renders no form, so it mints no synchronizer token"

    # An unauthorized caller: minimal chrome, and its own assets answer bare.
    auth.verdict = "forbid"
    refused = client.get("/admin/history", headers={"Accept": "text/html"})
    assert refused.status_code == 403
    assert refused.headers["cache-control"] == "no-store"
    assert "Access denied" in refused.text
    assert "Return to home" in refused.text
    assert 'href="/home"' in refused.text
    assert '<meta http-equiv="refresh"' not in refused.text
    assert "data-mode" not in refused.text, "the refusal carries no realtime badge"
    assert "polling mode" not in refused.text
    assert "<nav" not in refused.text, "the admin navigation leads only to pages that refuse it"
    assert "Back to Queues" not in refused.text
    referenced_assets = sorted(
        set(re.findall(r'(?:href|src)="(/admin/static/(?:admin\.css|chrome\.js))"', refused.text))
    )
    assert set(referenced_assets) == {
        "/admin/static/admin.css",
        "/admin/static/chrome.js",
    }, "the refusal page must link the assets it needs to render"
    auth_calls_at_refusal = auth.calls
    checkouts_at_refusal = pool.checkouts
    for asset_url in referenced_assets:
        asset = client.get(asset_url)
        assert asset.status_code == 200
        assert asset.headers["x-frame-options"] == "DENY"
        assert "frame-ancestors 'none'" in asset.headers.get_list("content-security-policy"), (
            "the admin's framing policy rides the asset beside the host's own"
        )
        assert asset.headers.get_list("set-cookie") == [], (
            "a Cache-Control: public asset must not carry a storable token"
        )
    assert auth.calls == auth_calls_at_refusal, "a static asset runs no auth dependency"
    assert pool.checkouts == checkouts_at_refusal, "a static asset never checks out"

    # Signed in: the shared combobox page, under the host's strict CSP.
    auth.verdict = "allow"
    page = client.get("/admin/history", headers={"Accept": "text/html"})
    assert page.status_code == 200
    assert [
        line for line in page.headers.get_list("set-cookie") if line.startswith("taskq_csrf_token=")
    ], "the page renders forms, so it mints the synchronizer token"
    assert '<meta http-equiv="refresh"' not in page.text, (
        "a reload would wipe operator-typed filter text and the open dropdown"
    )
    assert "<nav" in page.text, "the signed-in operator keeps the full admin chrome"

    parsed = ServedPage()
    parsed.feed(page.text)
    parsed.close()
    combobox_config = json.loads(parsed.island("taskq-status-combobox-config"))
    assert combobox_config["allStatuses"], "the combobox offers the status palette"
    assert 'x-data="statusCombobox"' in page.text, "the shared combobox markup renders"
    noscript = re.search(r"<noscript>(.*)</noscript>", page.text, re.DOTALL)
    assert noscript is not None, "a JS-disabled browser keeps the native multi-select"
    assert '<label for="history-filter-status"' in noscript.group(1)
    assert 'id="history-filter-status"' in noscript.group(1)
    assert 'name="status" multiple' in noscript.group(1)

    violations = _mounted_page_csp_violations("/admin/history", page)
    assert violations == [], "\n".join(violations)

    # The session expires underneath a poll of the jobs page.
    auth.verdict = "deny"
    expired = client.get("/admin/jobs", headers={"HX-Request": "true"})
    assert expired.status_code == 401
    assert expired.headers["hx-redirect"] == "/login?next=%2Fadmin%2Fjobs"
    assert expired.headers["cache-control"] == "no-store"

    host_answer = client.get("/host/teapot")
    assert (host_answer.status_code, host_answer.text) == (418, "the host's own answer"), (
        "the journey never touches the host's own dispatch outside the mount"
    )


def test_the_built_in_sso_allowlist_refuses_inside_the_mounted_router(
    stub_pool: _StubPool,
) -> None:
    """The shipped SSO dependency's verdicts, mounted for real.

    An anonymous browser navigation is handed to the SSO login route with no
    body to render, and an identity whose groups miss the allowlist — the
    caller who has already completed SSO — is refused with the minimal-chrome
    ``403`` and the host-home escape hatch instead of a redirect loop through
    the IdP.
    """
    pytest.importorskip("itsdangerous")
    from taskq.web.admin.auth._session import (  # pyright: ignore[reportPrivateUsage]  # Why: the dependency factory and its claims type are the contract this mount exercises.
        IdentityClaims,
        SessionManager,
        create_auth_dependency,
    )

    session_manager = SessionManager(
        secret="assembled-host-session-secret-32bytes", secure_cookie=False
    )
    sso_auth = create_auth_dependency(
        session_manager, allowed_groups=frozenset({"taskq-operators"}), login_path="/login"
    )
    app = FastAPI()

    @app.get("/login")
    async def host_login() -> HTMLResponse:  # pyright: ignore[reportUnusedFunction]  # Why: registered through the FastAPI decorator, which pyright cannot see.
        return HTMLResponse("<html><body><form>sign in</form></body></html>")

    @app.get("/home")
    async def host_home() -> HTMLResponse:  # pyright: ignore[reportUnusedFunction]  # Why: registered through the FastAPI decorator, which pyright cannot see.
        return HTMLResponse("<html><body>the host's home page</body></html>")

    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        stub_pool,
        auth_dependency=sso_auth,
        base_path="/admin",
        home_url="/home",
    )
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    client = TestClient(app, follow_redirects=False)

    anonymous = client.get("/admin/queues", headers={"Accept": "text/html"})
    assert anonymous.status_code == 302
    assert anonymous.headers["location"] == "/login"
    assert anonymous.headers["cache-control"] == "no-store"
    assert anonymous.content == b"", "a redirect needs no body"

    client.cookies.set(
        session_manager.cookie_name,
        session_manager.create_session_cookie(
            IdentityClaims(
                subject="contractor@example.com",
                email=None,
                groups=frozenset({"contractors"}),
                raw={},
            )
        ),
    )
    refused = client.get("/admin/queues", headers={"Accept": "text/html"})
    assert refused.status_code == 403
    assert "location" not in refused.headers, "a 403 must never hand the caller back to the IdP"
    assert refused.headers["cache-control"] == "no-store"
    assert "Access denied" in refused.text
    assert "Return to home" in refused.text
    assert 'href="/home"' in refused.text
    _assert_branded_minimal_chrome(refused.text)


def test_teardown_restores_the_assembled_host_after_serving(
    stub_pool: _StubPool,
) -> None:
    """The shutdown half of the assembled mount: after real traffic has run
    through the router, teardown deletes every canonical state key — nothing
    leaks into the host's next lifespan — and the host's own handler table is
    exactly what the host registered."""
    auth = _HostAuthDependency()
    auth.verdict = "allow"
    host = _assembled_embedded_host(auth, stub_pool)
    client = TestClient(host.app, follow_redirects=False)
    served = client.get("/admin/history", headers={"Accept": "text/html"})
    assert served.status_code == 200, served.text[:200]

    teardown_admin_state(host.app)

    assert not [attr for attr in _ADMIN_STATE_ATTRS if hasattr(host.app.state, attr)]
    assert host.app.exception_handlers == host.host_handlers
    answered = client.get("/host/teapot")
    assert (answered.status_code, answered.text) == (418, "the host's own answer"), (
        "the rebuilt dispatch answers with the host's own handler"
    )


# ── Two embedded hosts in one process, end to end ────────────────────────
#
# The assembled proof: two FastAPI hosts, each booted in a server's order
# (lifespan scope first, the lifespan body after) with its own admin bundle,
# keep their own exception delegation, their own measured database clock
# offset, and their own Redis verdict. Each host's lifespan stays open for
# its whole block - the way a served process runs it - so requests execute
# against live startup state and the teardown runs at block exit.


@asynccontextmanager
async def _embedded_host(
    *, backend: Any, redis_client: Any, host_marker: str
) -> AsyncGenerator[tuple[FastAPI, AdminBundle]]:
    """A host app with the admin mounted in a server's boot order, its
    lifespan live for the duration of the block.

    Yields the host and the bundle it serves, so a test can seed the
    bundle's caches the way a long-lived process would carry them; the
    lifespan runs its teardown when the block exits.
    """
    app = FastAPI()

    def host_os_handler(_request: Request, _exc: OSError) -> PlainTextResponse:
        return PlainTextResponse(host_marker, _HOST_HANDLED_STATUS)

    app.add_exception_handler(OSError, host_os_handler)

    @app.get("/host/failure")
    async def host_failure() -> None:
        raise TimeoutError("host route failed")

    @app.get("/host/lifespan-state")
    async def host_lifespan_state(request: Request) -> dict[str, str]:
        return {"pool": request.app.state.lifespan_pool}

    bundles: list[AdminBundle] = []

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncGenerator[None]:
        application.state.lifespan_pool = "open"
        try:
            assert application.middleware_stack is not None, (
                "the boot-order tripwire: the lifespan scope must reach "
                "app.__call__ before this body runs, so the stack is built "
                "before setup_admin_state registers anything"
            )
            bundle = create_router(
                _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
                base_path="/admin",
                backend=backend,
                redis_client=redis_client,
            )
            setup_admin_state(application, bundle)
            application.include_router(bundle.router, prefix="/admin")
            bundles.append(bundle)
            yield
        finally:
            application.state.lifespan_pool = "closed"

    app.router.lifespan_context = lifespan
    async with live_lifespan(app):
        yield app, bundles[0]


async def test_two_embedded_hosts_keep_their_own_handlers_caches_and_ages(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two embedded hosts in one process stay isolated end to end.

    Each host's own exception handler answers its own failing route; each
    app's pages render the age its own measured clock offset implies; and a
    healthy Redis on host A beside an unreachable Redis on host B reports
    real-time and polling-degraded on both the HTML badge and ``/sse/mode``,
    with one probe per app for the whole TTL window.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    entered_at = datetime.now(UTC) - timedelta(seconds=5)
    healthy = _RedisProbe(reachable=True)
    broken = _RedisProbe(reachable=False)

    async with (
        _embedded_host(
            backend=_ledger_entries_backend(entered_at), redis_client=healthy, host_marker="host-a"
        ) as (host_a, bundle_a),
        _embedded_host(
            backend=_ledger_entries_backend(entered_at), redis_client=broken, host_marker="host-b"
        ) as (host_b, bundle_b),
    ):
        # Host A's database clock runs five minutes ahead of A's own clock;
        # B's is aligned. Both measurements are still fresh, so neither page
        # re-probes.
        fresh_until = time.monotonic() + 60.0
        bundle_a.db_clock_offset.seconds = 300.0
        bundle_a.db_clock_offset.expires_at = fresh_until
        bundle_b.db_clock_offset.expires_at = fresh_until

        async with (
            httpx.AsyncClient(transport=httpx.ASGITransport(app=host_a), base_url="http://a") as a,
            httpx.AsyncClient(transport=httpx.ASGITransport(app=host_b), base_url="http://b") as b,
        ):
            assert (await a.get("/host/lifespan-state")).json() == {"pool": "open"}, (
                "host A requests must execute while its lifespan is live"
            )
            assert (await b.get("/host/lifespan-state")).json() == {"pool": "open"}, (
                "host B requests must execute while its lifespan is live"
            )

            failure_a = await a.get("/host/failure")
            failure_b = await b.get("/host/failure")
            assert (failure_a.status_code, failure_a.text) == (_HOST_HANDLED_STATUS, "host-a")
            assert (failure_b.status_code, failure_b.text) == (_HOST_HANDLED_STATUS, "host-b")

            page_a = await _read(a, "/admin/dead-letters")
            page_b = await _read(b, "/admin/dead-letters")

            assert "5 minutes ago" in page_a, "host A renders the age its own offset measured"
            assert "5 minutes ago" not in page_b, (
                "host B rendered host A's skew: the ages came from a shared offset"
            )

            assert 'data-mode="realtime"' in page_a
            assert 'data-mode="polling-degraded"' in page_b

            assert (await a.get("/admin/sse/mode")).json() == {"realtime": True}
            assert (await b.get("/admin/sse/mode")).json() == {"realtime": False}

        assert (healthy.ping_calls, broken.ping_calls) == (1, 1), (
            "each app probes its own Redis once per TTL: neither app's verdict "
            "reaches the other, and /sse/mode reuses the page's cache"
        )
        assert bundle_a.db_clock_offset is not bundle_b.db_clock_offset
        assert host_a.state.taskq_db_clock_offset is bundle_a.db_clock_offset
        assert host_b.state.taskq_redis_health_cache is bundle_b.redis_health_cache

    assert host_a.state.lifespan_pool == "closed", "host A's lifespan must close at block exit"
    assert host_b.state.lifespan_pool == "closed", "host B's lifespan must close at block exit"


async def test_live_lifespan_runs_teardown_when_the_body_fails() -> None:
    """A failing request block still closes its live lifespan before the
    original failure reaches the caller."""
    transitions: list[str] = []

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncGenerator[None]:
        transitions.append("started")
        try:
            yield
        finally:
            transitions.append("closed")

    app = FastAPI(lifespan=lifespan)
    with pytest.raises((RuntimeError, BaseExceptionGroup)) as exc_info:
        async with live_lifespan(app):
            raise RuntimeError("request block failed")

    failure: BaseException = exc_info.value
    if isinstance(failure, BaseExceptionGroup):
        assert len(failure.exceptions) == 1
        failure = failure.exceptions[0]
    assert isinstance(failure, RuntimeError)
    assert str(failure) == "request block failed"
    assert transitions == ["started", "closed"]


async def test_live_lifespan_surfaces_startup_failure_without_yielding() -> None:
    """A failed startup reaches the caller and never opens the request block."""

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncGenerator[None]:
        raise RuntimeError("startup failed")
        yield  # pragma: no cover - required by the async-contextmanager contract.

    app = FastAPI(lifespan=lifespan)
    with pytest.raises((RuntimeError, BaseExceptionGroup)) as exc_info:
        async with live_lifespan(app):
            pytest.fail("the request block ran despite startup failure")

    failure: BaseException = exc_info.value
    if isinstance(failure, BaseExceptionGroup):
        assert len(failure.exceptions) == 1
        failure = failure.exceptions[0]
    assert isinstance(failure, RuntimeError)
    assert str(failure) == "startup failed"


async def test_live_lifespan_runs_teardown_when_the_body_is_cancelled() -> None:
    """Cancelling the task inside the request block signals shutdown and
    awaits it before that cancellation reaches the caller."""
    transitions: list[str] = []
    body_started = asyncio.Event()

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncGenerator[None]:
        transitions.append("started")
        try:
            yield
        finally:
            transitions.append("closed")

    app = FastAPI(lifespan=lifespan)

    async def run_request_block() -> None:
        async with live_lifespan(app):
            body_started.set()
            await asyncio.Event().wait()

    body = asyncio.create_task(run_request_block())
    await body_started.wait()
    body.cancel()
    with pytest.raises(asyncio.CancelledError):
        await body

    assert transitions == ["started", "closed"]


async def test_rebuilt_bundle_keeps_clock_refresh_and_render_on_the_same_offset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Replacing a bundle must not disconnect its router's probe from its ages.

    The established repeated-setup path refreshes the host's state from a
    rebuilt bundle without requiring routes to be registered again. The
    already-included routes must refresh the same offset that the newly
    published template environment renders with.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    entered_at = datetime.now(UTC) - timedelta(seconds=5)
    backend = _ledger_entries_backend(entered_at)
    app = FastAPI()
    original = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        _StubPool(), base_path="/admin", backend=backend
    )
    setup_admin_state(app, original)
    app.include_router(original.router, prefix="/admin")

    rebuilt = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        _StubPool(), base_path="/admin", backend=backend
    )
    setup_admin_state(app, rebuilt)
    original.db_clock_offset.seconds = 120.0
    original.db_clock_offset.expires_at = time.monotonic() + 60.0
    rebuilt.db_clock_offset.seconds = 300.0
    rebuilt.db_clock_offset.expires_at = 0.0

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        html = await _read(client, "/admin/dead-letters")

    assert "5 minutes ago" not in html, (
        "the route refreshed the original bundle's offset but rendered through "
        "the rebuilt bundle's template filter"
    )
    assert re.search(r">(?:now|a second ago|\d+ seconds ago)</td>", html) is not None
    assert abs(rebuilt.db_clock_offset.seconds) < 10.0
    assert original.db_clock_offset.seconds == 120.0, (
        "the inactive bundle's cached measurement must remain untouched"
    )


async def test_rebuilt_bundle_moves_the_active_redis_health_cache(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repeated setup publishes the cache the existing pages and mode probe use."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    redis = _RedisProbe(reachable=True)
    app = FastAPI()
    original = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        _StubPool(), base_path="/admin", redis_client=redis
    )
    setup_admin_state(app, original)
    app.include_router(original.router, prefix="/admin")

    rebuilt = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        _StubPool(), base_path="/admin", redis_client=redis
    )
    setup_admin_state(app, rebuilt)
    original.redis_health_cache.ok = False
    original.redis_health_cache.expires_at = float("inf")
    rebuilt.redis_health_cache.ok = True
    rebuilt.redis_health_cache.expires_at = float("inf")

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        html = await _read(client, "/admin/queues")
        mode = await client.get("/admin/sse/mode")

    assert 'data-mode="realtime"' in html
    assert mode.status_code == 200
    assert mode.json() == {"realtime": True}
    assert redis.ping_calls == 0, "both surfaces should read the published warm cache"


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
    from tests.web_admin._fixtures import admin_app

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    app = admin_app(
        stub_pool,
        schema="taskq",
        base_path="/taskq",
        include_in_schema=True,
    )

    client = TestClient(app)
    paths = set(client.get("/openapi.json").json()["paths"].keys())
    assert "/taskq/queues" in paths
    assert "/taskq/sse/{topic}" in paths
    assert "/taskq/static/{path}" in paths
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


def test_oidc_sso_routes_excluded_from_openapi_by_default_and_opt_in() -> None:
    """The OIDC bundle's routes stay out of the host's OpenAPI schema by
    default (the same opt-out the admin router ships) and opt in through
    include_in_schema=True on create_oidc_auth itself — the SSO routes are
    mounted from the SSO factory, never from the admin router's flag."""
    pytest.importorskip("authlib")
    from taskq.web.admin.auth.oidc import OIDCAuthConfig, create_oidc_auth

    def _paths(*, include_in_schema: bool) -> set[str]:
        bundle = create_oidc_auth(
            OIDCAuthConfig(
                issuer="https://idp.test.invalid",
                client_id="test-client",
                client_secret="test-secret",
                redirect_uri="http://localhost:8080/admin/callback",
                session_secret="x" * 32,
                secure_cookie=False,
            ),
            base_path="/admin",
            include_in_schema=include_in_schema,
        )
        app = FastAPI()
        app.include_router(bundle.router, prefix="/admin")
        return set(TestClient(app).get("/openapi.json").json()["paths"].keys())

    assert _paths(include_in_schema=False) == set()
    assert _paths(include_in_schema=True) == {"/admin/login", "/admin/callback", "/admin/logout"}


def test_saml_sso_routes_excluded_from_openapi_by_default_and_opt_in() -> None:
    """The SAML bundle's routes stay out of the host's OpenAPI schema by
    default and opt in through include_in_schema=True on create_saml_auth
    itself — the SSO routes are mounted from the SSO factory, never from
    the admin router's flag."""
    pytest.importorskip("onelogin.saml2.auth")
    from taskq.web.admin.auth.saml import SAMLAuthConfig, create_saml_auth
    from tests._sso_saml_crypto import ACS_URL, IDP_CERT_PEM, IDP_ENTITY_ID, SP_ENTITY_ID

    def _paths(*, include_in_schema: bool) -> set[str]:
        bundle = create_saml_auth(
            SAMLAuthConfig(
                entity_id=SP_ENTITY_ID,
                acs_url=ACS_URL,
                idp_entity_id=IDP_ENTITY_ID,
                idp_sso_url="https://idp.test.invalid/sso",
                idp_x509_cert=IDP_CERT_PEM,
                session_secret="s" * 32,
                secure_cookie=False,
            ),
            base_path="/admin",
            include_in_schema=include_in_schema,
        )
        app = FastAPI()
        app.include_router(bundle.router, prefix="/admin")
        return set(TestClient(app).get("/openapi.json").json()["paths"].keys())

    assert _paths(include_in_schema=False) == set()
    assert _paths(include_in_schema=True) == {
        "/admin/login",
        "/admin/metadata",
        "/admin/callback",
        "/admin/logout",
    }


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
