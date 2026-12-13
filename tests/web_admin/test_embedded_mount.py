"""Behavioural tests for embedding the TaskQ admin router in a host FastAPI app.

Covers:
- Host ``app.state`` isolation (no clobber of ``app.state.settings`` or other host keys)
- Deferred and TaskQ-client wiring: resources bound at ``setup_admin_state``
  readiness, a client whose pool/backend/Redis rotate underneath it, and the
  teardown that releases them
- Custom CSRF-protected host routes registered on ``bundle.router``
- Host exception-handler delegation outside the admin mount
- Backwards-compatible fallback for manual legacy ``app.state`` wiring
- OpenAPI schema hygiene (``include_in_schema=False`` default across admin, progress, and SSO)
- Opt-in bare-prefix redirect (``redirect_bare_prefix=True``) ahead of an SPA catch-all,
  answered before the mount's dynamic dependencies and refusing unsafe query bytes

The auth boundary's error surfaces and login hand-offs live in
``test_auth_rerouting.py``; the one-browser assembled journey in
``test_assembled_host.py``.
"""

from __future__ import annotations

import asyncio
import re
import time
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import cached_property, partial
from html import escape
from typing import Annotated, Any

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
from taskq.exceptions import ClientNotOpenError
from taskq.settings import TaskQSettings
from taskq.web._sse_limit import acquire_pool_listen_slot
from taskq.web.admin import (
    AdminBundle,
    AdminPoolUnavailableError,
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
from taskq.web.admin._factory import (  # pyright: ignore[reportPrivateUsage]  # Why: this module owns the legacy app.state dependency fallback contract and the backend dependency.
    get_actor_fire_policies,
    get_backend,
)
from taskq.web.admin._state import (  # pyright: ignore[reportPrivateUsage]  # Why: the live-resolution leaf is the contract these tests pin; it is not a public surface.
    _ADMIN_STATE_ATTRS,
    resolve_live_backend,
)
from taskq.web.progress import create_router as create_progress_router
from tests._job_record import full_record

from . import CheckoutRecordingPool, StubBackend, StubRecord, _StubPool
from ._fixtures import (
    ADMIN_MOUNT_TOPOLOGIES,
    ADMIN_MOUNT_TOPOLOGY_IDS,
    MountedAdminTopology,
    UnreachablePgPool,
    assert_branded_minimal_chrome,
    legacy_wired_admin_app,
    live_lifespan,
    mounted_admin_client,
)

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
    is shared mode and publishes ``None``. Readiness-time resource bindings
    stay on ``app.state`` rather than being written back to the bundle."""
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


def test_pool_unavailable_handler_survives_admin_setup_and_teardown(
    stub_pool: _StubPool,
) -> None:
    """The host's baseline pool-outage handler works before setup, delegates
    outside the active admin mount, and returns after teardown."""

    def host_pool_handler(_request: Request, _exc: AdminPoolUnavailableError) -> PlainTextResponse:
        return PlainTextResponse(
            "host pool unavailable", status_code=503, headers={"Retry-After": "17"}
        )

    app = FastAPI()
    app.add_exception_handler(AdminPoolUnavailableError, host_pool_handler)

    @app.get("/host-pool")
    async def host_pool() -> None:  # pyright: ignore[reportUnusedFunction]  # Why: registered through the FastAPI decorator.
        raise AdminPoolUnavailableError("host resolver has no live pool")

    client = TestClient(app)
    bundle = _deferred_bundle()
    app.include_router(bundle.router, prefix="/admin")

    def assert_host_handler_answers(path: str = "/host-pool") -> None:
        response = client.get(path)
        assert response.status_code == 503
        assert response.text == "host pool unavailable"
        assert response.headers["retry-after"] == "17"

    assert_host_handler_answers()
    assert_host_handler_answers("/admin/queues")

    setup_admin_state(app, bundle, pg_pool=stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    assert_host_handler_answers()

    app.state.taskq_pg_pool = None
    admin_response = client.get("/admin/queues", headers={"Accept": "text/html"})
    assert admin_response.status_code == 503
    assert "The queue database is unreachable" in admin_response.text
    assert admin_response.headers["retry-after"] == "5"

    teardown_admin_state(app)
    assert_host_handler_answers()
    assert_host_handler_answers("/admin/queues")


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
        pytest.param("backend", StubBackend(), id="backend"),
        pytest.param("redis_client", object(), id="redis-client"),
    ],
)
def test_setup_refuses_a_client_alongside_resources_it_owns(resource: str, value: Any) -> None:
    """A client carries its own backend and Redis client: supplying either at
    readiness would leave two live resources competing. A pool is not one of
    them: ``pg_pool=`` is the supported admin primary pool override."""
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
        app.state.pg_pool = _StubPool()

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


@pytest.mark.parametrize(
    "client_at_construction",
    [True, False],
    ids=["client-at-construction", "client-at-readiness"],
)
async def test_a_construction_time_client_stream_alias_stays_shared_across_lifespans(
    client_at_construction: bool,
) -> None:
    """A client pool named as the construction-time stream pool remains shared
    mode after rotation and teardown, rather than returning as a dedicated
    connection to the retired pool in the next lifespan. The client's own
    origin does not exempt the alias: the stream pool is the bundle's
    construction input whether the client was wired at construction or
    arrives at readiness."""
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
        bundle = _deferred_bundle(
            client=tq if client_at_construction else None,
            stream_pool=tq.pg_pool,
        )
        setup_admin_state(app, bundle, client=None if client_at_construction else tq)

        assert app.state.taskq_stream_pool is None
        assert get_stream_pool(_request_for(app)) is pools[0]

        await tq.reload_credentials()
        teardown_admin_state(app)
        setup_admin_state(app, bundle, client=None if client_at_construction else tq)

        assert app.state.taskq_stream_pool is None, (
            "a new lifespan must not resurrect the retired pool as a dedicated stream pool"
        )
        assert get_stream_pool(_request_for(app)) is pools[1]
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


# ── Dedicated ``pg_pool`` override alongside ``client=`` ──────────────
# A host that mounts the admin UI beside a TaskQ client may keep a dedicated
# read-sized pool for admin rendering. The client stays authoritative for the
# schema, the lifecycle, the backend-mediated mutations, and the rotating
# Redis handle; every admin read and pool-mediated write takes the override.


def _render_pool(progress_seq: int = 1) -> CheckoutRecordingPool:
    """A render-capable override pool that records checkouts and answers the
    nested progress read."""
    pool = CheckoutRecordingPool()
    pool.scripts["SELECT progress_state, progress_seq, status"] = [
        {
            "progress_state": {"step": progress_seq},
            "progress_seq": progress_seq,
            "status": "running",
        }
    ]
    return pool


@pytest.mark.parametrize(
    "client_at_construction",
    [True, False],
    ids=["client-at-construction", "client-at-readiness"],
)
@pytest.mark.parametrize(
    "pool_at_construction",
    [True, False],
    ids=["pool-at-construction", "pool-at-readiness"],
)
async def test_every_wiring_shape_routes_admin_reads_through_the_pool_override(
    client_at_construction: bool, pool_at_construction: bool
) -> None:
    """Each of the four construction/readiness shapes serves pages, the bounded
    read adapter, and nested progress through the override pool, while the
    backend and Redis client still resolve live from the mounted client."""
    render = _render_pool(progress_seq=7)
    client_pool = CheckoutRecordingPool()
    redis_probe = _RedisProbe(reachable=False)
    tq = TaskQ(pool=client_pool, schema="taskq", redis_client=redis_probe)  # type: ignore[arg-type]  # Why: caller-owned resources at construction, the established convention.
    await tq.open()
    app = FastAPI()
    try:
        at_construction: dict[str, Any] = {}
        at_readiness: dict[str, Any] = {}
        (at_construction if client_at_construction else at_readiness)["client"] = tq
        (at_construction if pool_at_construction else at_readiness)["pg_pool"] = render
        bundle = _deferred_bundle(**at_construction)
        setup_admin_state(app, bundle, **at_readiness)
        app.include_router(bundle.router, prefix="/admin")

        client_checkouts = client_pool.checkouts
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            pages = await client.get("/admin/queues")
            assert pages.status_code == 200, pages.text[:200]
            dead_letters = await client.get("/admin/dead-letters")
            assert dead_letters.status_code == 200, dead_letters.text[:200]
            progress = await client.get(f"/admin/jobs/api/job/{new_uuid()}/state")

        assert progress.status_code == 200, progress.text[:200]
        assert progress.json()["progress_seq"] == 7
        assert render.checkouts > 0, "admin reads must go through the override pool"
        assert client_pool.checkouts == client_checkouts, (
            "no admin read may touch the client's own pool while an override serves"
        )
        assert app.state.taskq_pg_pool is render
        assert resolve_live_backend(app.state) is tq.backend
        assert get_redis_client(_request_for(app)) is redis_probe
    finally:
        await tq.close()


async def test_a_cancel_writes_its_audit_row_through_the_pool_override_not_the_clients_pool(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """An audited mutation under a ``pg_pool=`` override keeps the two owners
    split: the cancel's job read and write go through the mounted client's own
    backend (its pool), while the audit row and the cancel-event fold ride the
    override.

    The attribution is observable here and not in the assembled
    real-PostgreSQL lifecycle test, whose two pools share one database: the
    mutation statements are scripted on the client's pool only and the audit
    statements on the override only, so the stub's fail-closed rule means
    neither write could have landed on the other pool. An audit writer
    regressed onto the client's pool degrades loudly
    (``admin-audit-record-failed``) instead of landing unattributed.
    """
    render = CheckoutRecordingPool()
    client_pool = CheckoutRecordingPool()
    job_id = new_uuid()
    client_pool.scripts['SELECT * FROM "taskq".jobs WHERE id = $1'] = StubRecord(
        full_record(job_id=job_id)
    )
    client_pool.scripts["FROM prev p LEFT JOIN upd u ON TRUE"] = StubRecord(
        {"applied_status": "pending"}
    )
    # The audit row's INSERT and the cancel-event fold's UPDATE are scripted
    # on the override only: the client's pool fails them closed, so a writer
    # regressed there degrades loudly instead of landing unattributed.
    render.scripts['INSERT INTO "taskq".admin_audit'] = "INSERT 0 1"
    render.scripts['UPDATE "taskq".job_events'] = "UPDATE 1"
    redis_probe = _RedisProbe(reachable=False)
    tq = TaskQ(pool=client_pool, schema="taskq", redis_client=redis_probe)  # type: ignore[arg-type]  # Why: caller-owned resources at construction, the established convention.
    await tq.open()
    app = FastAPI()
    try:
        bundle = _deferred_bundle(client=tq)
        setup_admin_state(app, bundle, pg_pool=render)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        app.include_router(bundle.router, prefix="/admin")

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test", follow_redirects=False
        ) as client:
            page = await client.get("/admin/queues")
            assert page.status_code == 200, page.text[:200]
            token = client.cookies.get("taskq_csrf_token")
            assert token is not None, "the page render minted the CSRF cookie"

            client_checkouts = client_pool.checkouts
            render_checkouts = render.checkouts
            cancelled = await client.post(
                f"/admin/jobs/{job_id}/cancel",
                data={"csrf_token": token, "reason": "attribution check"},
            )

        assert cancelled.status_code == 303, cancelled.text[:200]
        assert client_pool.checkouts > client_checkouts, (
            "the cancel's job read and write must go through the client's own pool"
        )
        assert render.checkouts > render_checkouts, (
            "the audit row and the cancel-event fold must check out the override"
        )
        audit_degradations = [
            event
            for event in structlog_capture
            if event["event"] in ("admin-audit-record-failed", "admin-audit-cancel-fold-failed")
        ]
        assert not audit_degradations, (
            "the audit row and the fold must land on the override rather than degrade: "
            f"{audit_degradations}"
        )
    finally:
        await tq.close()


@pytest.mark.parametrize(
    "client_at_construction",
    [True, False],
    ids=["client-at-construction", "client-at-readiness"],
)
@pytest.mark.parametrize(
    "alias_at_construction",
    [True, False],
    ids=["alias-at-construction", "alias-at-readiness"],
)
async def test_a_client_pool_override_normalizes_and_follows_credential_rotation(
    client_at_construction: bool,
    alias_at_construction: bool,
) -> None:
    """Passing the client's own pool as the override is the same wiring as no
    override at all: it is stored as shared mode, so a later
    ``reload_credentials()`` reaches the admin surface through repeated setup
    and a fresh lifespan instead of holding the retired pool. The client's own
    origin does not exempt a construction-time alias: the pool is the bundle's
    construction input whether the client was wired at construction or
    arrives at readiness."""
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
        bundle = _deferred_bundle(
            client=tq if client_at_construction else None,
            pg_pool=tq.pg_pool if alias_at_construction else None,
        )
        setup_admin_state(
            app,
            bundle,
            client=None if client_at_construction else tq,
            pg_pool=None if alias_at_construction else tq.pg_pool,
        )
        app.include_router(bundle.router, prefix="/admin")

        assert app.state.taskq_pg_pool is None, (
            "the client's own pool is not an override and is stored as shared mode"
        )
        assert get_pg_pool(_request_for(app)) is pools[0]

        await tq.reload_credentials()
        setup_admin_state(app, bundle)

        assert app.state.taskq_pg_pool is None
        assert get_pg_pool(_request_for(app)) is pools[1], (
            "a repeated setup must not resurrect the retired client pool"
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            assert (await client.get("/admin/queues")).status_code == 200
            progress = await client.get(f"/admin/jobs/api/job/{new_uuid()}/state")
        assert progress.status_code == 200, progress.text[:200]
        assert progress.json()["progress_seq"] == 2

        teardown_admin_state(app)
        setup_admin_state(app, bundle, client=None if client_at_construction else tq)

        assert app.state.taskq_pg_pool is None
        assert get_pg_pool(_request_for(app)) is pools[1], (
            "a new lifespan must not resurrect the retired construction-time alias"
        )
    finally:
        await tq.close()


async def test_a_host_pool_override_swap_reaches_pages_the_read_adapter_and_nested_progress() -> (
    None
):
    """A host rotating ``app.state.taskq_pg_pool`` moves pages, the cached
    bounded read adapter, and nested progress onto the replacement without a
    rebuild, and a repeated no-argument setup adopts the swap."""
    tq = TaskQ(pool=_StubPool(), schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    retired = _render_pool(progress_seq=1)
    rotated = _render_pool(progress_seq=2)
    app = FastAPI()
    try:
        await tq.open()
        bundle = _deferred_bundle(client=tq)
        setup_admin_state(app, bundle, pg_pool=retired)
        app.include_router(bundle.router, prefix="/admin")

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            assert (await client.get("/admin/queues")).status_code == 200
            assert (await client.get("/admin/dead-letters")).status_code == 200
            adapter = app.state.taskq_pool_backend
            assert adapter is not None

            retired_checkouts = retired.checkouts
            rotated_checkouts = rotated.checkouts
            app.state.taskq_pg_pool = rotated

            assert (await client.get("/admin/queues")).status_code == 200
            assert (await client.get("/admin/dead-letters")).status_code == 200
            progress = await client.get(f"/admin/jobs/api/job/{new_uuid()}/state")

        assert retired.checkouts == retired_checkouts, "the retired render pool must stop serving"
        assert rotated.checkouts > rotated_checkouts
        assert progress.status_code == 200, progress.text[:200]
        assert progress.json()["progress_seq"] == 2
        assert app.state.taskq_pool_backend is adapter, (
            "the cached read adapter resolves the live pool per checkout"
        )

        setup_admin_state(app, bundle)

        assert app.state.taskq_pg_pool is rotated
        assert get_pg_pool(_request_for(app)) is rotated
    finally:
        await tq.close()


@pytest.mark.parametrize(
    "pool_at_construction",
    [True, False],
    ids=["pool-at-construction", "pool-at-readiness"],
)
async def test_a_cleared_pool_override_reverts_to_the_clients_live_pool(
    pool_at_construction: bool,
) -> None:
    """A host that clears ``app.state.taskq_pg_pool`` to ``None`` moves the
    admin surface back onto the client's own pool, and a repeated no-argument
    setup adopts the cleared value instead of resurrecting the retired
    override, whether that override came from construction or readiness."""
    tq = TaskQ(pool=_ClosableStubPool(progress_seq=3), schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    render = _render_pool()
    await tq.open()
    app = FastAPI()
    try:
        bundle = _deferred_bundle(
            client=tq,
            pg_pool=render if pool_at_construction else None,
        )
        setup_admin_state(
            app,
            bundle,
            pg_pool=None if pool_at_construction else render,
        )
        app.include_router(bundle.router, prefix="/admin")

        app.state.taskq_pg_pool = None
        assert get_pg_pool(_request_for(app)) is tq.pg_pool

        setup_admin_state(app, bundle)

        assert app.state.taskq_pg_pool is None
        assert get_pg_pool(_request_for(app)) is tq.pg_pool
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            progress = await client.get(f"/admin/jobs/api/job/{new_uuid()}/state")
        assert progress.status_code == 200, progress.text[:200]
        assert progress.json()["progress_seq"] == 3
    finally:
        await tq.close()


def test_a_cleared_raw_pool_fails_readiness_instead_of_resurrecting_the_bundles_pool(
    stub_pool: _StubPool,
) -> None:
    """Raw wiring is presence-sensitive too: clearing the live pool makes the
    next readiness call refuse for want of a pool rather than quietly serving
    from the construction-time one the host retired."""
    app = FastAPI()
    bundle = _deferred_bundle(pg_pool=stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    setup_admin_state(app, bundle)
    app.state.taskq_pg_pool = None

    with pytest.raises(RuntimeError, match="no PostgreSQL pool"):
        setup_admin_state(app, bundle)

    assert app.state.taskq_pg_pool is None


async def test_a_closed_client_fails_closed_while_the_host_pool_override_stays_open() -> None:
    """The client's lifecycle outranks the override: closing it fails every
    admin surface closed even though the host pool is open and never touched,
    and reopening restores service without re-wiring."""
    tq = TaskQ(pool=_StubPool(), schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    render = _render_pool()
    app = FastAPI()
    try:
        await tq.open()
        bundle = _deferred_bundle(client=tq)
        setup_admin_state(app, bundle, pg_pool=render)
        app.include_router(bundle.router, prefix="/admin")

        await tq.close()
        checkouts_before = render.checkouts

        for dependency in (get_pg_pool, get_backend, get_redis_client):
            with pytest.raises(AdminPoolUnavailableError) as refusal:
                dependency(_request_for(app))
            assert isinstance(refusal.value.__cause__, ClientNotOpenError), (
                "the public outage must retain the client's lifecycle failure as its cause"
            )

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

            nested = await client.get(f"/admin/jobs/api/job/{new_uuid()}/state")
            assert nested.status_code == 503
            assert nested.json() == {"detail": "postgres_unavailable"}

            assert render.checkouts == checkouts_before, (
                "a closed client must never fall through to the live host pool"
            )

            await tq.open()
            assert (await client.get("/admin/queues")).status_code == 200
            restored = await client.get(f"/admin/jobs/api/job/{new_uuid()}/state")

        assert restored.status_code == 200, restored.text[:200]
        assert restored.json()["progress_seq"] == 1
        assert render.checkouts > checkouts_before, "reopening serves through the override again"
    finally:
        await tq.close()


async def test_a_stream_pool_shares_the_override_or_stays_dedicated() -> None:
    """``stream_pool`` is normalized against the live primary pool, which under
    an override is the override: naming it publishes shared mode, a distinct
    pool stays dedicated."""
    tq = TaskQ(pool=_StubPool(), schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    render = _StubPool()
    dedicated = _StubPool()
    await tq.open()
    try:
        shared_app = FastAPI()
        shared_bundle = _deferred_bundle(client=tq)
        setup_admin_state(shared_app, shared_bundle, pg_pool=render, stream_pool=render)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        assert shared_app.state.taskq_stream_pool is None, (
            "the override is not a second pool: the streams share it"
        )
        assert get_stream_pool(_request_for(shared_app)) is render

        dedicated_app = FastAPI()
        dedicated_bundle = _deferred_bundle(client=tq)
        setup_admin_state(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
            dedicated_app, dedicated_bundle, pg_pool=render, stream_pool=dedicated
        )
        assert dedicated_app.state.taskq_stream_pool is dedicated
        assert get_stream_pool(_request_for(dedicated_app)) is dedicated
    finally:
        await tq.close()


async def test_a_stream_pool_naming_the_clients_pool_is_refused_before_any_state_change() -> None:
    """A distinct override with ``stream_pool=client.pg_pool`` is refused: the
    client's rotation would strand the override and LISTEN would spend the
    client pool's whole dedicated budget. Nothing is published first."""
    tq = TaskQ(pool=_StubPool(), schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    await tq.open()
    app = FastAPI()
    try:
        bundle = _deferred_bundle(client=tq)
        with pytest.raises(ValueError, match=r"stream_pool=client\.pg_pool is unsafe"):
            setup_admin_state(app, bundle, pg_pool=_StubPool(), stream_pool=tq.pg_pool)

        assert not hasattr(app.state, "taskq_client")
        assert not hasattr(app.state, "taskq_pg_pool")
        assert not hasattr(app.state, "taskq_stream_pool")
    finally:
        await tq.close()


@pytest.mark.parametrize(
    ("resource", "value"),
    [
        pytest.param("backend", StubBackend(), id="backend"),
        pytest.param("redis_client", object(), id="redis-client"),
    ],
)
async def test_attaching_a_client_to_an_active_raw_bundle_refuses_bound_resources(
    resource: str, value: Any
) -> None:
    """Split-phase wiring cannot smuggle the raw-to-client loophole: a client
    attached to an active raw bundle that readiness bound a backend or Redis
    client on is refused, because the client owns both."""
    tq = TaskQ(pool=_StubPool(), schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    await tq.open()
    try:
        app = FastAPI()
        bundle = _deferred_bundle(pg_pool=_StubPool())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        setup_admin_state(app, bundle, **{resource: value})

        with pytest.raises(ValueError, match=f"client= supplies its own {resource}"):
            setup_admin_state(app, bundle, client=tq)

        assert app.state.taskq_client is None
    finally:
        await tq.close()


async def test_attaching_a_client_adopts_cleared_raw_backend_and_redis_bindings() -> None:
    """Clearing the live backend and Redis handles retires them before a
    client takes over. Their construction-time copies must not reappear as
    conflicts or bindings when the active pool-only bundle attaches it."""
    render = _render_pool(progress_seq=4)
    tq = TaskQ(pool=_StubPool(), schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    await tq.open()
    app = FastAPI()
    try:
        bundle = _deferred_bundle(
            pg_pool=render,
            backend=StubBackend(),
            redis_client=object(),
        )
        setup_admin_state(app, bundle)
        app.state.taskq_backend = None
        app.state.taskq_redis_client = None

        setup_admin_state(app, bundle, client=tq)

        assert app.state.taskq_client is tq
        assert app.state.taskq_pg_pool is render
        assert app.state.taskq_backend is None
        assert app.state.taskq_redis_client is None
        assert resolve_live_backend(app.state) is tq.backend
    finally:
        await tq.close()


async def test_a_pool_only_raw_bundle_promotes_its_pool_when_a_client_is_attached() -> None:
    """An active raw bundle with nothing but a pool has no competing resource,
    so attaching a client is allowed and promotes that pool to the override:
    the host keeps rendering through it while the client takes over lifecycle
    and mutations."""
    render = _render_pool(progress_seq=4)
    tq = TaskQ(pool=_StubPool(), schema="taskq")  # type: ignore[arg-type]  # Why: caller-owned pool at construction, the established convention.
    await tq.open()
    app = FastAPI()
    try:
        bundle = _deferred_bundle(pg_pool=render)
        setup_admin_state(app, bundle)
        assert app.state.taskq_client is None
        assert app.state.taskq_pg_pool is render

        setup_admin_state(app, bundle, client=tq)

        assert app.state.taskq_client is tq
        assert app.state.taskq_pg_pool is render, "the active raw pool becomes the override"
        assert resolve_live_backend(app.state) is tq.backend

        app.include_router(bundle.router, prefix="/admin")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            assert (await client.get("/admin/queues")).status_code == 200
            progress = await client.get(f"/admin/jobs/api/job/{new_uuid()}/state")
        assert progress.status_code == 200, progress.text[:200]
        assert progress.json()["progress_seq"] == 4
    finally:
        await tq.close()


async def test_a_client_wired_override_rebinds_after_teardown_across_lifespans() -> None:
    """The override is per-lifespan state like every other live binding: a
    teardown releases it, and the same deferred bundle accepts a fresh client
    and render pool on the next lifespan."""
    app = FastAPI()
    bundle = _deferred_bundle()
    app.include_router(bundle.router, prefix="/admin")
    renders = [_render_pool(progress_seq=1), _render_pool(progress_seq=2)]
    clients = [TaskQ(pool=_StubPool(), schema="taskq") for _ in renders]  # type: ignore[arg-type]  # Why: caller-owned pools at construction, the established convention.
    for client in clients:
        await client.open()

    try:
        for index, (client, render) in enumerate(zip(clients, renders, strict=True)):
            setup_admin_state(app, bundle, client=client, pg_pool=render)
            assert app.state.taskq_pg_pool is render
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as http_client:
                progress = await http_client.get(f"/admin/jobs/api/job/{new_uuid()}/state")
            assert progress.status_code == 200, progress.text[:200]
            assert progress.json()["progress_seq"] == index + 1

            teardown_admin_state(app)

            assert not hasattr(app.state, "taskq_client")
            assert not hasattr(app.state, "taskq_pg_pool")
            assert bundle.pg_pool is None and bundle.client is None
    finally:
        teardown_admin_state(app)
        for client in clients:
            await client.close()


# ── Custom CSRF-protected host routes ─────────────────────────────────
# A host adds its own form routes to the embedded admin by registering them
# on ``bundle.router`` before ``app.include_router(...)``: every custom route
# registered after factory construction uses the admin's CSRF route class, so
# the first GET mints the synchronizer token and its HttpOnly cookie, and the
# host's POST validates the pair with the public ``validate_csrf`` dependency. The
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
    "topology",
    ADMIN_MOUNT_TOPOLOGIES,
    ids=ADMIN_MOUNT_TOPOLOGY_IDS,
)
def test_admin_request_classification_holds_in_every_embedding_topology(
    topology: MountedAdminTopology,
) -> None:
    """Inside every mounting shape, an admin failure is the admin's to render.

    The router's app-internal mount prefix - not the browser-visible
    ``base_path`` - is what tells an admin request from a host request: a
    dedicated sub-application leaves the router at the sub-app's root, while
    ``include_router(prefix=...)`` carries the prefix in the host's route
    table. A silent misclassification replaces the branded 503 with a plain
    500 and the machine envelope with an HTML page, so each surface is
    asserted independently.
    """
    client = mounted_admin_client(UnreachablePgPool(), topology)

    page = client.get(f"{topology.request_prefix}/queues", headers={"Accept": "text/html"})
    assert page.status_code == 503, page.text[:200]
    assert page.headers["content-type"].startswith("text/html")
    assert "TaskQ Admin" in page.text
    assert page.headers["retry-after"] == "5"

    machine = client.get(f"{topology.request_prefix}/jobs/count", headers={"Accept": "text/html"})
    assert machine.status_code == 503
    assert machine.json() == {"detail": "postgres_unavailable"}
    assert machine.headers["retry-after"] == "2"

    missing = client.get(f"{topology.request_prefix}/no-such-page", headers={"Accept": "text/html"})
    assert missing.status_code == 404
    assert missing.headers["content-type"].startswith("text/html")
    assert "TaskQ Admin" in missing.text


def test_admin_request_classification_supports_a_non_ascii_mount() -> None:
    """A legal internationalized mount keeps the admin's error surfaces.

    The mount prefix comes from URL generation while request routing uses the
    decoded ASGI path; those representations must not make the whole mount look
    like host routes.
    """
    app = FastAPI()
    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        UnreachablePgPool(), base_path="/tâskq"
    )
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix=bundle.base_path)
    client = TestClient(app, raise_server_exceptions=False)

    page = client.get("/tâskq/queues", headers={"Accept": "text/html"})
    assert page.status_code == 503, page.text[:200]
    assert "TaskQ Admin" in page.text

    machine = client.get("/tâskq/jobs/count", headers={"Accept": "text/html"})
    assert machine.status_code == 503
    assert machine.json() == {"detail": "postgres_unavailable"}


def test_rebuilt_bundle_keeps_a_root_mounted_sub_app_behind_a_proxy_root() -> None:
    """Replacing a bundle does not require replacing its already-mounted router.

    The existing routes keep serving from the rebuilt bundle's state. Behind a
    proxy root, the installation must still resolve that original router's
    root-mounted position rather than mistaking the sub-app's mount for an
    app-internal router prefix.
    """
    sub_app = FastAPI()
    original = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        UnreachablePgPool(), base_path="/admin"
    )
    sub_app.include_router(original.router)
    setup_admin_state(sub_app, original)
    app = FastAPI()
    app.mount("/admin", sub_app)

    rebuilt = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        UnreachablePgPool(), base_path="/admin"
    )
    setup_admin_state(sub_app, rebuilt)
    client = TestClient(app, root_path="/edge", raise_server_exceptions=False)

    page = client.get("/edge/admin/queues", headers={"Accept": "text/html"})
    assert page.status_code == 503, page.text[:200]
    assert "TaskQ Admin" in page.text

    machine = client.get("/edge/admin/jobs/count", headers={"Accept": "text/html"})
    assert machine.status_code == 503
    assert machine.json() == {"detail": "postgres_unavailable"}


def test_a_root_path_matching_the_base_path_does_not_hijack_host_routes() -> None:
    """``--root-path /admin`` next to an admin included at ``/admin`` doubles
    the prefix: the host's ``/foo`` route is the browser's ``/admin/foo``, and
    is outside the admin mount the router itself sits under. It must keep its
    own plain 500 rather than being answered by the admin's 503 surface, while
    a genuine admin request under the doubled path still classifies as one.
    """
    app = FastAPI()

    @app.get("/foo")
    async def host_failure() -> None:
        raise OSError("host route failed")

    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        UnreachablePgPool(), base_path="/admin"
    )
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    client = TestClient(app, root_path="/admin", raise_server_exceptions=False)

    host_route = client.get("/admin/foo")
    assert host_route.status_code == 500, host_route.text[:200]
    assert "TaskQ Admin" not in host_route.text

    admin_page = client.get("/admin/admin/queues", headers={"Accept": "text/html"})
    assert admin_page.status_code == 503, admin_page.text[:200]
    assert "TaskQ Admin" in admin_page.text

    admin_machine = client.get("/admin/admin/jobs/count")
    assert admin_machine.status_code == 503
    assert admin_machine.json() == {"detail": "postgres_unavailable"}


def test_a_host_index_route_cannot_stand_in_for_the_admin_mount() -> None:
    """The admin's mount prefix comes from its own index route, not from a
    route named like one a host may already own. A host ``/`` route (the
    conventional ``index`` name) must keep its own failure surface, and the
    admin's own pages must keep theirs.
    """
    app = FastAPI()

    @app.get("/", name="index")
    async def host_home() -> None:
        raise OSError("host home failed")

    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        UnreachablePgPool(), base_path="/admin"
    )
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    client = TestClient(app, raise_server_exceptions=False)

    host_home_response = client.get("/")
    assert host_home_response.status_code == 500, host_home_response.text[:200]
    assert "TaskQ Admin" not in host_home_response.text

    admin_page = client.get("/admin/queues", headers={"Accept": "text/html"})
    assert admin_page.status_code == 503, admin_page.text[:200]
    assert "TaskQ Admin" in admin_page.text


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


def test_a_mounted_router_refuses_a_rebuilt_bundle_with_a_different_workflow_surface() -> None:
    """Route registration cannot change under an already-mounted router.

    Accepting the rebuilt state would leave the old workflow routes serving
    beside templates that hide their links. Refuse before replacing any state.
    """
    pool = _StubPool()
    pool.scripts["d.deferring, d.next_fire"] = []
    app = FastAPI()
    original = create_router(pool, base_path="/admin", enable_workflows=True)
    setup_admin_state(app, original)
    app.include_router(original.router, prefix="/admin")
    assert str(app.url_path_for(app.state.taskq_exception_handlers.index_route_name)) == "/admin/"
    rebuilt = create_router(pool, base_path="/admin", enable_workflows=False)

    with pytest.raises(ValueError, match=r"enable_workflows.*already-mounted router"):
        setup_admin_state(app, rebuilt)

    client = TestClient(app)
    assert client.get("/admin/workflows").status_code == 200
    queues = client.get("/admin/queues")
    assert queues.status_code == 200
    assert 'href="/admin/workflows"' in queues.text
    assert app.state.taskq_workflows_enabled is True


@pytest.mark.parametrize(
    ("original_enabled", "rebuilt_enabled"),
    [(True, False), (False, True)],
    ids=["disable", "enable"],
)
@pytest.mark.parametrize(
    "rebuilt_base_path", ["/admin", "/backoffice"], ids=["same-mount", "moved-mount"]
)
def test_a_mounted_router_refuses_a_workflow_surface_change_after_teardown(
    original_enabled: bool, rebuilt_enabled: bool, rebuilt_base_path: str
) -> None:
    """Teardown releases request state, not the routes still mounted on the app.

    A later lifespan cannot publish templates that disagree with those routes,
    including when the rebuilt bundle also moves the browser-visible mount:
    the construction-time guard must still reject the rebuilt bundle.
    """
    pool = _StubPool()
    app = FastAPI()
    original = create_router(pool, base_path="/admin", enable_workflows=original_enabled)
    setup_admin_state(app, original)
    app.include_router(original.router, prefix="/admin")
    teardown_admin_state(app)
    rebuilt = create_router(pool, base_path=rebuilt_base_path, enable_workflows=rebuilt_enabled)

    with pytest.raises(ValueError, match=r"enable_workflows.*already-mounted router"):
        setup_admin_state(app, rebuilt)

    assert not [attr for attr in _ADMIN_STATE_ATTRS if hasattr(app.state, attr)]


def test_a_bundle_may_choose_its_workflow_surface_before_the_router_is_mounted() -> None:
    """The rebuild guard does not strand a host that has only published state."""
    pool = _StubPool()
    app = FastAPI()
    setup_admin_state(app, create_router(pool, base_path="/admin", enable_workflows=True))
    rebuilt = create_router(pool, base_path="/admin", enable_workflows=False)

    setup_admin_state(app, rebuilt)
    app.include_router(rebuilt.router, prefix="/admin")

    assert TestClient(app).get("/admin/workflows").status_code == 404
    assert app.state.taskq_workflows_enabled is False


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


def test_mount_prefix_resolution_caches_lazily_and_invalidates_on_rebuild(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Mount prefix lookup resolves lazily after late ``include_router``,
    reuses the cached prefix across host and admin error classifications
    without repeating ``app.url_path_for`` scans, and invalidates when a
    rebuilt installation moves the mount."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    app = FastAPI()
    original_url_path_for = app.url_path_for
    lookup_calls: list[str] = []

    def counting_url_path_for(name: str, **path_params: Any) -> Any:
        lookup_calls.append(name)
        return original_url_path_for(name, **path_params)

    monkeypatch.setattr(app, "url_path_for", counting_url_path_for)

    first_bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        UnreachablePgPool(), base_path="/admin"
    )
    setup_admin_state(app, first_bundle)
    assert lookup_calls == [], (
        "setup_admin_state must not scan routes eagerly before include_router"
    )

    client = TestClient(app, raise_server_exceptions=False)
    pre_include_miss = client.get("/host/before-include", headers={"Accept": "text/html"})
    assert pre_include_miss.status_code == 404
    assert "TaskQ Admin" not in pre_include_miss.text
    assert len(lookup_calls) == 1

    # Adding the router changes the route table, invalidating the cached miss.
    app.include_router(first_bundle.router, prefix="/admin")

    first_host_404 = client.get("/host/missing-1", headers={"Accept": "text/html"})
    assert first_host_404.status_code == 404
    assert "TaskQ Admin" not in first_host_404.text
    assert len(lookup_calls) == 2

    # Repeated host 404s and admin error renders reuse the cached prefix.
    for path in ("/host/missing-2", "/host/missing-3"):
        resp = client.get(path, headers={"Accept": "text/html"})
        assert resp.status_code == 404
        assert "TaskQ Admin" not in resp.text

    admin_page = client.get("/admin/queues", headers={"Accept": "text/html"})
    assert admin_page.status_code == 503
    assert "TaskQ Admin" in admin_page.text

    admin_machine = client.get("/admin/jobs/count")
    assert admin_machine.status_code == 503
    assert admin_machine.json() == {"detail": "postgres_unavailable"}
    assert len(lookup_calls) == 2, "cached mount prefix must avoid repeated url_path_for scans"

    # Rebuilding and moving the mount invalidates the cache on setup_admin_state.
    second_bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        UnreachablePgPool(), base_path="/backoffice"
    )
    setup_admin_state(app, second_bundle)
    app.include_router(second_bundle.router, prefix="/backoffice")

    old_prefix_404 = client.get("/admin/no-such-page", headers={"Accept": "text/html"})
    assert old_prefix_404.status_code == 404
    assert "TaskQ Admin" not in old_prefix_404.text
    assert len(lookup_calls) == 3

    moved_page = client.get("/backoffice/queues", headers={"Accept": "text/html"})
    assert moved_page.status_code == 503
    assert "TaskQ Admin" in moved_page.text

    moved_machine = client.get("/backoffice/jobs/count")
    assert moved_machine.status_code == 503
    assert moved_machine.json() == {"detail": "postgres_unavailable"}
    assert len(lookup_calls) == 3, "moved mount prefix must be cached after first lookup"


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
        redirect_bare_prefix=True,
    )

    client = TestClient(app)
    paths = set(client.get("/openapi.json").json()["paths"].keys())
    assert "/taskq" in paths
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
#
# The redirect runs before the router's dynamic dependencies, so it is the
# proof of the static-asset exemption for a second route: no authentication,
# no host post-auth guard, no pool checkout, no CSRF cookie.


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


# The credential the recording gate below accepts. A request without it is
# refused, so one mount proves both that the bare prefix skips the gate and
# that the mount root still runs it.
_ADMIN_CREDENTIAL_HEADER = "x-admin-test-credential"
_ADMIN_CREDENTIAL_VALUE = "granted"

# The one refusal body both unsafe-query paths answer with.
_INVALID_QUERY_DETAIL = b'{"detail":"invalid query string"}'


@dataclass
class _BarePrefixMount:
    """A mounted admin app whose dynamic dependencies record every call."""

    app: FastAPI
    pool: CheckoutRecordingPool
    auth_calls: list[str]
    host_calls: list[str]

    @cached_property
    def client(self) -> TestClient:
        """A sync client over the mount, built only where a test asks for one.

        The scope-level tests drive ``app`` through ASGI directly; keeping the
        sync client lazy keeps it out of their event loop entirely.
        """
        return TestClient(self.app)


def _mount_bare_prefix_admin(
    *,
    login_url: str | None = None,
    home_url: str | None = None,
) -> _BarePrefixMount:
    """Mount the admin at ``/taskq`` with the bare-prefix redirect enabled.

    The auth gate passes only for a request carrying the granted credential,
    so the counters below distinguish "the redirect skipped the dependency"
    from "the dependency is not wired at all".
    """
    pool = CheckoutRecordingPool()
    auth_calls: list[str] = []
    host_calls: list[str] = []

    def credential_auth(request: Request) -> None:
        granted = request.headers.get(_ADMIN_CREDENTIAL_HEADER) == _ADMIN_CREDENTIAL_VALUE
        auth_calls.append("granted" if granted else "anonymous")
        if not granted:
            raise HTTPException(status_code=401, detail="Unauthorized")

    def host_guard() -> None:
        host_calls.append("host")

    bundle = create_router(
        pool,  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        base_path="/taskq",
        redirect_bare_prefix=True,
        auth_dependency=credential_auth,
        dependencies=[Depends(host_guard)],
        login_url=login_url,
        home_url=home_url,
    )
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/taskq")
    return _BarePrefixMount(app=app, pool=pool, auth_calls=auth_calls, host_calls=host_calls)


@pytest.mark.parametrize(
    "query",
    [
        pytest.param("", id="no-query"),
        pytest.param("?tab=archived&next=//evil.example", id="parameters-and-doubled-slash"),
        pytest.param("?a=1&a=2", id="repeated-parameter"),
        pytest.param("?a=%2F%20x", id="existing-escapes"),
        pytest.param("?a=%250d", id="double-encoded-cr"),
        pytest.param(
            "?a=%C3%A9",
            id="encoded-non-ascii",
        ),
    ],
)
def test_bare_prefix_redirect_skips_dynamic_dependencies(query: str) -> None:
    """The canonicalization answers before authentication, the host's
    post-auth guards, and the request caches, on both GET and HEAD.

    The exact ``Location`` shows the query survives byte for byte, and the
    counters show no dynamic work happened while building it.
    """
    mount = _mount_bare_prefix_admin()

    for send in (mount.client.get, mount.client.head):
        response = send(f"/taskq{query}", follow_redirects=False)
        assert response.status_code == 307
        assert response.headers["location"] == f"/taskq/{query}"
        assert response.headers["x-frame-options"] == "DENY"
        assert response.headers.get_list("content-security-policy") == ["frame-ancestors 'none'"]
        assert response.headers.get_list("set-cookie") == []

    assert mount.auth_calls == []
    assert mount.host_calls == []
    assert mount.pool.checkouts == 0


def test_bare_prefix_redirect_exemption_leaves_the_mount_guards_live() -> None:
    """Non-vacuity: the same mount still refuses a caller the gate never
    cleared, and still charges the one cold clock-offset checkout below the
    mount root. The redirect's freedom is an exemption, not an unwired app."""
    mount = _mount_bare_prefix_admin()

    refused = mount.client.get("/taskq/", follow_redirects=False)
    assert refused.status_code == 401
    assert mount.auth_calls == ["anonymous"]
    assert mount.host_calls == []
    assert mount.pool.checkouts == 0, "a refused caller never reaches the request caches"

    allowed = mount.client.get(
        "/taskq/",
        headers={_ADMIN_CREDENTIAL_HEADER: _ADMIN_CREDENTIAL_VALUE},
        follow_redirects=False,
    )
    assert allowed.status_code == 302
    assert allowed.headers["location"] == "queues"
    assert mount.auth_calls == ["anonymous", "granted"]
    assert mount.host_calls == ["host"]
    assert mount.pool.checkouts == 1, "the cold clock-offset probe is exactly one checkout"


@dataclass(frozen=True)
class _RawAsgiResponse:
    """What the app sent for one request driven with bytes a URL cannot carry."""

    status: int
    headers: httpx.Headers
    body: bytes


async def _drive_raw_query(
    app: FastAPI,
    *,
    method: str,
    path: str,
    query_string: bytes,
    headers: Sequence[tuple[bytes, bytes]] = (),
) -> _RawAsgiResponse:
    """Drive one ASGI request whose query string is raw bytes.

    ``httpx``/``TestClient`` build a URL from text, so a query carrying invalid
    UTF-8 or a bare CR cannot be sent through them; the scope below is the only
    way to reach the route with the bytes a server would hand it.
    """
    status = 0
    raw_headers: list[tuple[bytes, bytes]] = []
    chunks: list[bytes] = []

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: dict[str, Any]) -> None:
        nonlocal status
        if message["type"] == "http.response.start":
            status = int(message["status"])
            raw_headers.extend(message["headers"])
        elif message["type"] == "http.response.body":
            chunks.append(message.get("body", b""))

    await app(
        {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": "1.1",
            "method": method,
            "scheme": "http",
            "path": path,
            "raw_path": path.encode("ascii"),
            "query_string": query_string,
            "root_path": "",
            "headers": [(b"host", b"test"), *headers],
            "client": ("127.0.0.1", 1234),
            "server": ("test", 80),
        },
        receive,
        send,
    )
    return _RawAsgiResponse(
        status=status,
        headers=httpx.Headers(
            [(name.decode("latin-1"), value.decode("latin-1")) for name, value in raw_headers]
        ),
        body=b"".join(chunks),
    )


async def test_bare_prefix_redirect_accepts_valid_utf8_query_bytes() -> None:
    """Valid non-ASCII UTF-8 is preserved through the redirect's encoding,
    rather than being confused with the malformed bytes refused below."""
    mount = _mount_bare_prefix_admin()

    response = await _drive_raw_query(
        mount.app, method="GET", path="/taskq", query_string="q=é".encode()
    )

    assert response.status == 307
    assert response.headers["location"] == "/taskq/?q=%C3%A9"
    assert mount.auth_calls == []
    assert mount.host_calls == []
    assert mount.pool.checkouts == 0


@pytest.mark.parametrize(
    "query_string",
    [
        pytest.param(b"a=1\rX-Injected: 1", id="raw-carriage-return"),
        pytest.param(b"a=1\nX-Injected: 1", id="raw-line-feed"),
        pytest.param(b"a=1\r\nX-Injected: 1", id="raw-crlf"),
        pytest.param(b"a=%0d", id="encoded-cr"),
        pytest.param(b"a=%0D", id="encoded-cr-uppercase"),
        pytest.param(b"a=%0a", id="encoded-line-feed"),
        pytest.param(b"a=%0A", id="encoded-line-feed-uppercase"),
        pytest.param(b"a=%0D%0A", id="encoded-crlf-mixed-case"),
        pytest.param(b"a=\xff", id="invalid-utf8"),
        pytest.param(b"a=1\r\n\xff", id="invalid-utf8-after-crlf"),
    ],
)
async def test_bare_prefix_redirect_rejects_unsafe_query_bytes(query_string: bytes) -> None:
    """Raw or encoded CR/LF and bytes that are not UTF-8 are refused before a
    ``Location`` is built and before any dependency runs.

    The 400 is framed and cookie-free like any other admin refusal. The body is
    asserted on GET only: whether a HEAD response carries one is the server's
    business, not the app's.
    """
    mount = _mount_bare_prefix_admin()

    for method in ("GET", "HEAD"):
        response = await _drive_raw_query(
            mount.app, method=method, path="/taskq", query_string=query_string
        )
        assert response.status == 400, (method, query_string)
        assert "location" not in response.headers
        assert response.headers["x-frame-options"] == "DENY"
        assert response.headers.get_list("content-security-policy") == ["frame-ancestors 'none'"]
        assert not any(
            line.startswith("taskq_csrf_token=") for line in response.headers.get_list("set-cookie")
        )
        if method == "GET":
            assert response.body == _INVALID_QUERY_DETAIL

    assert mount.auth_calls == []
    assert mount.host_calls == []
    assert mount.pool.checkouts == 0


@pytest.mark.parametrize(
    "query_string",
    [
        pytest.param(b"a=%0d", id="encoded-cr"),
        pytest.param(b"a=1\r\nX-Injected: 1", id="raw-crlf"),
        pytest.param(b"a=\xff", id="invalid-utf8"),
        pytest.param(b"a=1\r\n\xff", id="invalid-utf8-after-crlf"),
    ],
)
async def test_bare_prefix_redirect_refuses_unsafe_query_in_pre_auth_chrome(
    query_string: bytes,
) -> None:
    """A browser navigation carrying any refused query input receives the
    admin's branded 400 page in pre-auth minimal chrome: authentication is
    never consulted on the bare-prefix redirect, so the refusal runs no
    dependencies and mints no CSRF cookie."""
    mount = _mount_bare_prefix_admin()

    response = await _drive_raw_query(
        mount.app,
        method="GET",
        path="/taskq",
        query_string=query_string,
        headers=[(b"accept", b"text/html")],
    )

    assert response.status == 400
    assert "location" not in response.headers
    assert response.headers["x-frame-options"] == "DENY"
    assert response.headers.get_list("content-security-policy") == ["frame-ancestors 'none'"]
    assert not response.headers.get_list("set-cookie")
    assert "text/html" in response.headers["content-type"]
    assert_branded_minimal_chrome(response.body.decode("utf-8"), base_path="/taskq")
    assert mount.auth_calls == []
    assert mount.host_calls == []
    assert mount.pool.checkouts == 0


async def test_undecodable_query_bytes_preserve_admin_and_host_error_responses() -> None:
    """Undecodable query bytes must not turn wrapped admin or host HTTP errors
    into 500s when the error boundary classifies or renders the refusal."""
    mount = _mount_bare_prefix_admin()

    admin_json = await _drive_raw_query(
        mount.app,
        method="GET",
        path="/taskq/queues",
        query_string=b"a=\xff",
    )
    assert admin_json.status == 401
    assert admin_json.headers["x-frame-options"] == "DENY"
    assert admin_json.headers.get_list("content-security-policy") == ["frame-ancestors 'none'"]
    assert admin_json.body == b'{"detail":"Unauthorized"}'

    admin_html = await _drive_raw_query(
        mount.app,
        method="GET",
        path="/taskq/queues",
        query_string=b"a=\xff",
        headers=[(b"accept", b"text/html")],
    )
    assert admin_html.status == 401
    assert admin_html.headers["x-frame-options"] == "DENY"
    assert "text/html" in admin_html.headers["content-type"]
    assert_branded_minimal_chrome(admin_html.body.decode("utf-8"), base_path="/taskq")

    host_404 = await _drive_raw_query(
        mount.app,
        method="GET",
        path="/no-such-host-route",
        query_string=b"a=\xff",
    )
    assert host_404.status == 404
    assert host_404.body == b'{"detail":"Not Found"}'
    assert mount.auth_calls == ["anonymous", "anonymous"]
    assert mount.host_calls == []
    assert mount.pool.checkouts == 0


async def test_undecodable_query_bytes_survive_auth_redirect_and_home_links() -> None:
    """With ``login_url`` and ``home_url`` configured, undecodable query bytes
    still answer the intended 302 login hand-off (dropping the unsafe return-to
    query) and branded bare-prefix 400 rather than raising a 500."""
    mount = _mount_bare_prefix_admin(login_url="/login", home_url="/")

    login_handoff = await _drive_raw_query(
        mount.app,
        method="GET",
        path="/taskq/queues",
        query_string=b"a=\xff",
        headers=[(b"accept", b"text/html")],
    )
    assert login_handoff.status == 302
    assert login_handoff.headers["location"] == "/login"

    bare_refusal = await _drive_raw_query(
        mount.app,
        method="GET",
        path="/taskq",
        query_string=b"a=\xff",
        headers=[(b"accept", b"text/html")],
    )
    assert bare_refusal.status == 400
    assert "text/html" in bare_refusal.headers["content-type"]
    body = bare_refusal.body.decode("utf-8")
    assert_branded_minimal_chrome(body, base_path="/taskq")
    assert 'href="/"' in body


def _cookie_scheme_mismatch_events(
    logs: list[structlog.types.EventDict],
) -> list[structlog.types.EventDict]:
    """The HTTPS cookie-scheme warnings captured during one test."""
    return [event for event in logs if event.get("event") == "admin-ui-cookie-scheme-mismatch"]


def test_bare_prefix_redirect_carries_configured_framing_over_https(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """GET and HEAD carry the configured framing policy, and neither reaches the
    CSRF route class that warns about a plaintext cookie over HTTPS."""
    monkeypatch.setenv("TASKQ_ADMIN_UI_FRAME_ANCESTORS", "self")
    mount = _mount_bare_prefix_admin()

    for send in (mount.client.get, mount.client.head):
        response = send("https://testserver/taskq", follow_redirects=False)
        assert response.status_code == 307
        assert response.headers["x-frame-options"] == "SAMEORIGIN"
        assert "frame-ancestors 'self'" in response.headers["content-security-policy"]

    assert _cookie_scheme_mismatch_events(structlog_capture) == []

    # The same scheme over the dynamic route class does warn, so the empty list
    # above is the redirect's exemption rather than a log that never fires.
    assert mount.client.get("https://testserver/taskq/").status_code == 401
    assert len(_cookie_scheme_mismatch_events(structlog_capture)) == 1
