"""Fixtures for the taskq.web.admin test suite, registered from the root conftest.

These fixtures live here instead of ``tests/web_admin/conftest.py``.
Pytest 9.1.1 drops a nested conftest's fixtures for a file revisited
non-adjacently in the argument list: with
``pytest tests/web_admin/a.py tests/test_root.py tests/web_admin/b.py`` every
test in ``b.py`` errors with "fixture 'stub_pool' not found" while the same
files in adjacent order pass (pytest-dev/pytest#14971; the fix landed on
pytest main after 9.1.1 and is backported on the 9.1.x branch, but no release
carried it at the time of writing). Because ``tests/conftest.py`` is loaded
for every test regardless of argument order, registering the fixtures from
there removes the dependence on conftest adjacency.

The one autouse fixture here is path-gated: it mutates process env, so it
applies only to tests under ``tests/web_admin/``, not suite-wide.

Shared stub classes live in the package ``__init__.py`` so they can be
imported explicitly where type annotations need them, and the real-PostgreSQL
app/client helpers at the bottom of this module are the one construction of
"mount the admin router over a migrated schema" for the suites that drive the
served pages.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import os
import re
import shutil
import subprocess
from collections.abc import AsyncGenerator, Callable, Generator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import cache
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, NoReturn, cast
from uuid import UUID

import httpx
import pytest
import structlog
import structlog.types
import yaml

if TYPE_CHECKING:
    import asyncpg
    from fastapi import FastAPI, Request
    from fastapi.testclient import TestClient

    from taskq.backend.postgres import PostgresBackend
    from taskq.settings import TaskQSettings
    from taskq.web.admin import AdminBundle

from . import RENDER_ONLY_SCRIPTS
from . import StubBackend as _StubBackend
from . import StubPool as _StubPool
from . import StubRecord as _StubRecord

_WEB_ADMIN_DIR = Path(__file__).resolve().parent
_REPO_ROOT = _WEB_ADMIN_DIR.parents[1]


@cache
def compose_redis_image() -> str:
    """Return the root ``docker-compose.yml`` Redis service image.

    Deriving the tag from the compose file keeps the hypertables admin suites'
    broker aligned with the compose stack across automated image bumps instead
    of duplicating literals that drift silently.
    """
    compose_path = _REPO_ROOT / "docker-compose.yml"
    document: object = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    if not isinstance(document, dict):
        raise ValueError(f"{compose_path}: top-level document is not a mapping")
    services: object = cast("dict[str, object]", document).get("services")
    if not isinstance(services, dict):
        raise ValueError(f"{compose_path}: `services` is not a mapping")
    redis_service: object = cast("dict[str, object]", services).get("redis")
    if not isinstance(redis_service, dict):
        raise ValueError(f"{compose_path}: service 'redis' is missing or not a mapping")
    image: object = cast("dict[str, object]", redis_service).get("image")
    if not isinstance(image, str) or not image.strip():
        raise ValueError(f"{compose_path}: service 'redis' has a missing or non-string image")
    return image


# ── Autouse fixtures ──────────────────────────────────────────────────────


@pytest.fixture(autouse=True)
def _dev_env(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: pytest autouse fixture consumed by test runner via parameter injection.
    """Set TASKQ_ENVIRONMENT=dev and TASKQ_ADMIN_ACTIONS_ENABLED=true for all
    web_admin tests so create_router's fail-closed auth check does not raise
    and mutation endpoints (run-now, retry, cancel) are accessible.

    TASKQ_ADMIN_UI_SECURE_COOKIES=false for the same reason: TestClient speaks
    http://testserver, and httpx (like a browser) refuses to store a Secure
    cookie received over plain http. With the production default the CSRF
    cookie would never reach the jar, so every GET-then-POST test would fail
    with a 403 that says nothing about the behaviour under test. Tests that
    assert on the Secure flag itself set the variable explicitly.

    Tests that need non-dev or actions-disabled behavior override these with
    their own monkeypatch.setenv.

    Registered from the root conftest (see the module docstring for why), so
    the env mutation is gated to ``tests/web_admin/`` paths: every other test
    in the suite runs with ambient env, exactly as before this fixture existed
    at that level.
    """
    path = getattr(request, "path", None)
    if path is None or not Path(path).is_relative_to(_WEB_ADMIN_DIR):
        return
    set_admin_test_env(monkeypatch)


def set_admin_test_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Set the environment the real admin router needs under test.

    One definition for every suite that builds ``create_router`` outside
    ``tests/web_admin/`` (whose autouse fixture cannot reach it): dev bypasses
    the fail-closed auth default, actions-enabled opens the mutation routes,
    and ``TASKQ_ADMIN_UI_SECURE_COOKIES=false`` lets httpx store the CSRF
    cookie over ``http://test``. A test asserting on the Secure flag itself
    overrides that variable after this call.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")


# ── Fixtures ────────────────────────────────────────────────────────────


@pytest.fixture()
def structlog_capture() -> Generator[list[structlog.types.EventDict], None, None]:
    """Capture structlog events during a test and restore configuration after."""
    with structlog.testing.capture_logs() as logs:
        yield logs


# ── The render tier's named page scripts ────────────────────────────────
#
# The render-only tests (nav structure, table headers, pagination bars,
# styling) drive pages that legitimately query: the render fixture scripts
# each page's own list/count statement once, centrally, with the empty-page
# answer — a named script per page, never a blind default (the fail-closed
# rule). A render test needing rows scripts the page's fragment with them;
# the page's happy-path data belongs to the real-PG packs
# (tests/test_web_admin_integration.py, tests/test_web_admin_actors.py,
# tests/test_insights.py, tests/web_admin/test_batch_detail_pg.py).


@pytest.fixture()
def stub_pool() -> _StubPool:
    """Provide a fresh _StubPool instance for each test.

    The pool carries the render tier's own page scripts (the stub module's
    :data:`RENDER_ONLY_SCRIPTS`): the render-only tests' pages answer
    empty through NAMED scripts, never blind defaults. A test scripting
    its own rows mutates ``stub_pool.scripts``."""
    return _StubPool()


@pytest.fixture()
def make_app(stub_pool: _StubPool) -> Callable[..., Any]:
    """Factory fixture: returns a callable that creates a TestClient with a stub pool.

    Usage::

        def test_foo(make_app: Callable[..., TestClient]) -> None:
            client = make_app()                      # default
            client = make_app(auth_dependency=deny)   # with kwargs
            client = make_app(pool=recording_pool)    # a test-specific pool double
    """
    return make_admin_client_factory(default_pool=stub_pool)


#: The two mount styles an admin test client can be assembled through.
Assembly = Literal["legacy", "shared-blueprint"]


def _hashable_kwarg_value(value: object) -> object:
    """Canonical hashable forms for the structural containers the API accepts."""
    if isinstance(value, (set, frozenset)):
        return tuple(sorted(value))
    if isinstance(value, (list, tuple)):
        return tuple(value)
    return value


def make_admin_client_factory(
    *,
    assembly: Assembly = "legacy",
    default_pool: Any | None = None,
) -> Callable[..., Any]:
    """Build the admin test-client factory for one mount *assembly*.

    ``"legacy"`` forwards every keyword to ``create_router`` exactly as the
    historical ``make_app`` fixture did. ``"shared-blueprint"`` splits the
    keywords the way a compile-once host does: those naming
    ``compile_admin_router`` parameters (with ``enable_workflows=None``,
    the factory's follow-settings spelling, resolving to ``True`` because a
    compiled table never reads settings) compile one blueprint per distinct
    structural combination, and every remaining keyword binds per call -
    so repeated calls with the same structural keywords share one frozen
    router while each call gets its own app, bundle, and state. The split
    reads ``compile_admin_router``'s own signature rather than a hand-kept
    keyword list, so a parameter moved between compile and bind re-routes
    here without an edit.
    """
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from taskq.web.admin import compile_admin_router, create_router, setup_admin_state

    def _mounted_client(bundle: AdminBundle) -> TestClient:
        app = FastAPI()
        setup_admin_state(app, bundle)
        app.include_router(bundle.router)
        return TestClient(app)

    if assembly == "legacy":

        def legacy_factory(*, pool: Any | None = None, **router_kwargs: Any) -> TestClient:
            bundle = create_router(default_pool if pool is None else pool, **router_kwargs)
            return _mounted_client(bundle)

        return legacy_factory

    compile_time_names = frozenset(inspect.signature(compile_admin_router).parameters)
    compiled: dict[tuple[object, ...], Any] = {}

    def blueprint_factory(*, pool: Any | None = None, **router_kwargs: Any) -> TestClient:
        compile_kwargs = {
            name: router_kwargs.pop(name) for name in compile_time_names if name in router_kwargs
        }
        enable_workflows = compile_kwargs.pop("enable_workflows", None)
        compile_kwargs["enable_workflows"] = True if enable_workflows is None else enable_workflows
        key = tuple(
            sorted((name, _hashable_kwarg_value(value)) for name, value in compile_kwargs.items())
        )
        blueprint = compiled.get(key)
        if blueprint is None:
            blueprint = compiled[key] = compile_admin_router(**compile_kwargs)
        bundle = blueprint.bind(default_pool if pool is None else pool, **router_kwargs)
        return _mounted_client(bundle)

    return blueprint_factory


def two_apps_sharing_one_admin_router(
    *,
    assembly: Assembly,
    pools: Sequence[Any] | None = None,
    redis_clients: Sequence[Any] | None = None,
    settings: Sequence[TaskQSettings] | None = None,
) -> list[FastAPI]:
    """Two apps serving one admin router, assembled the way *assembly* mounts it.

    Both arms share one route table across the two apps - the legacy arm
    through one ``create_router`` bundle mounted twice, the blueprint arm
    through one compiled blueprint bound once per app - so a test
    parameterized over both proves per-app isolation holds on either mount
    style. ``"legacy"`` builds the bundle pool-less (the deferred shape)
    and binds each app's pool and Redis as ``setup_admin_state`` readiness
    overrides; distinct per-app *settings* are assigned onto
    ``app.state.taskq_settings`` after setup, the legacy mount's only
    per-app settings mechanism. ``"shared-blueprint"`` passes each app's
    pool, Redis, and settings straight into ``bind(...)`` and never
    touches ``app.state.taskq_settings`` after setup, so bind-time
    settings isolation is what that arm exercises. Omitted *pools* supply
    a fresh stub pool per app on either arm.
    """
    from fastapi import FastAPI

    from taskq.web.admin import compile_admin_router, create_router, setup_admin_state

    app_pools: list[Any] = list(pools) if pools is not None else [_StubPool(), _StubPool()]
    app_redis: list[Any] = list(redis_clients) if redis_clients is not None else [None, None]
    app_settings: list[Any] = list(settings) if settings is not None else [None, None]

    apps: list[FastAPI] = []
    if assembly == "legacy":
        bundle = create_router(base_path="/admin")
        for pool, redis in zip(app_pools, app_redis, strict=True):
            app = FastAPI()
            setup_admin_state(app, bundle, pg_pool=pool, redis_client=redis)
            app.include_router(bundle.router, prefix="/admin")
            apps.append(app)
        for app, app_setting in zip(apps, app_settings, strict=True):
            if app_setting is not None:
                app.state.taskq_settings = app_setting
        return apps

    blueprint = compile_admin_router(enable_workflows=True, base_path="/admin")
    for pool, redis, app_setting in zip(app_pools, app_redis, app_settings, strict=True):
        bundle = blueprint.bind(pool, redis_client=redis, settings=app_setting)
        app = FastAPI()
        setup_admin_state(app, bundle)
        app.include_router(bundle.router, prefix="/admin")
        apps.append(app)
    return apps


@pytest.fixture()
def make_app_with_backend(stub_pool: _StubPool) -> Callable[..., Any]:
    """Factory fixture: returns a callable that creates a TestClient with a stub backend.

    Accepts a ``backend`` kwarg; defaults to a fresh :class:`StubBackend`.
    """
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from taskq.web.admin import create_router, setup_admin_state

    def _factory(**router_kwargs: object) -> tuple[TestClient, _StubBackend]:
        backend = router_kwargs.pop("backend", _StubBackend())  # pyright: ignore[reportAssignmentType]
        bundle = create_router(stub_pool, backend=backend, **router_kwargs)  # pyright: ignore[reportArgumentType]
        app = FastAPI()
        setup_admin_state(app, bundle)
        app.include_router(bundle.router)
        return TestClient(app), backend  # pyright: ignore[reportReturnType]

    return _factory


# ── The strict-CSP contract's representative rows ───────────────────────
#
# One row per detail template: enough for that page to render its real markup,
# which is what the response contract and the runtime proof need. The rows are
# not a schema census - a template that starts reading a new column renders an
# empty field here just as it would for a sparse real row - so the suites that
# own each page's content still carry its data pins. The job row is the shape
# the job detail route's ``SELECT *`` projects; the workflow root is the run
# header a node-free run carries.

_CSP_ROW_TIME = datetime(2026, 9, 27, 12, 0, 0, tzinfo=UTC)
_CSP_JOB_ID = "0198e2a7-9c1b-7c6a-b2f5-3f4a5b6c7d8e"
_CSP_WORKER_ID = "00000000-0000-0000-0000-000000000002"
_CSP_BATCH_ID = "00000000-0000-0000-0000-000000000001"
_CSP_DEAD_LETTER_ID = "018f2f70-0000-7000-8000-000000000000"

_CSP_JOB_ROW = _StubRecord(
    id=_CSP_JOB_ID,
    actor="send_email",
    queue="default",
    status="running",
    priority=0,
    attempt=1,
    max_attempts=3,
    retry_kind="transient",
    scheduled_at=_CSP_ROW_TIME,
    started_at=_CSP_ROW_TIME,
    finished_at=None,
    progress_state={"step": "stage", "percent": 50},
    progress_seq=2,
    payload=None,
    metadata=None,
    result=None,
    error_class=None,
    error_message=None,
    error_traceback=None,
    tags=[],
    trace_id=None,
    span_id=None,
    locked_by_worker="w12345678",
    lock_expires_at=_CSP_ROW_TIME,
    cancel_requested_at=None,
    cancel_phase=0,
    step_key=None,
    idempotency_key=None,
    idempotency_scope="",
    payload_schema_ver=1,
    schedule_to_close=None,
    start_to_close=None,
    heartbeat_timeout=None,
    last_heartbeat_at=None,
    result_size_bytes=None,
    result_expires_at=None,
    archived_at=None,
)

_CSP_WORKER_ROW = _StubRecord(
    id=_CSP_WORKER_ID,
    hostname="worker-1",
    pid=42,
    queues=["default"],
    last_seen_at=_CSP_ROW_TIME,
    started_at=_CSP_ROW_TIME,
    is_leader=True,
    is_alive=True,
    last_seen_age_s=1.0,
    running_jobs=1,
)

_CSP_BATCH_ROW = _StubRecord(
    id=_CSP_BATCH_ID,
    queue="default",
    status="running",
    expected_size=2,
    consecutive_failures=0,
    failure_threshold=3,
    finalizer_job_id=None,
    originating_actor="send_email",
    created_at=_CSP_ROW_TIME,
    completed_at=None,
    metadata={},
)

_CSP_WORKFLOW_ROOT_ROW = _StubRecord(
    id=_CSP_JOB_ID,
    actor="demo_flow",
    status="succeeded",
    created_at=_CSP_ROW_TIME,
    finished_at=_CSP_ROW_TIME,
    cancel_requested_at=None,
    error_class=None,
    error_message=None,
    workflow="demo_flow",
    parent_flow_id=None,
)

#: The scripted pool's answers. The render tier's named page scripts
#: (``RENDER_ONLY_SCRIPTS``) answer the list pages; the entries here are
#: inserted ahead of them because a detail route's read carries a more
#: specific fragment of the same statement family - the worker overview and
#: its drilldown share one SELECT head, and only the drilldown appends
#: ``WHERE w.id = $2``, so fragment order decides which row type a checkout
#: is answered with.
_CSP_SCRIPTS: dict[str, object] = {
    # worker detail: the shared SELECT head narrowed to one worker
    "WHERE w.id = $2": _CSP_WORKER_ROW,
    # job detail: the row, its attempts/events, and its audit trail
    'SELECT * FROM "taskq".jobs WHERE id = $1': _CSP_JOB_ROW,
    'FROM "taskq".job_attempts WHERE job_id': [],
    'FROM "taskq".job_events WHERE job_id': [],
    "target_type = 'job' AND target_id": [],
    # worker detail: its running jobs and recent attempts
    "WHERE locked_by_worker = $1 AND status = 'running'": [],
    'FROM "taskq".job_attempts WHERE worker_id': [],
    # batch detail: the batch, its status counts, archived-member count, and
    # member page
    "finalizer_job_id, originating_actor, created_at, completed_at, metadata": _CSP_BATCH_ROW,
    "SELECT status, count(*) AS count": [],
    "FROM \"taskq\".jobs_archive WHERE metadata->>'batch_id'": 0,
    "SELECT id, actor, queue, status, attempt, max_attempts, retry_kind": [],
    # workflow detail: the run's root row, then the empty node, edge, hold,
    # child-flow and map-progress reads of a node-free run
    "metadata->>'parent_flow_id' AS parent_flow_id": _CSP_WORKFLOW_ROOT_ROW,
    "j.metadata->>'flow_id')::uuid = $1::uuid": [],
    'FROM "taskq".wf_signals WHERE workflow_id': [],
    "CROSS JOIN LATERAL jsonb_array_elements_text": [],
    # the workflows list and the insights page's aggregates
    "d.deferring": [],
    "WITH due AS (": [],
    "SELECT u.queue,": [],
    "SELECT ac.actor,": [],
    "SELECT s.id AS schedule_id": [],
}

#: Every Admin GET route that returns HTML, keyed by the router's path
#: template and mapped to a URL that renders its real template over
#: :data:`_CSP_SCRIPTS`. The strict-CSP response contract proves it covers
#: exactly the router's HTML route table, so a page added later fails that
#: proof until it is audited here; the runtime proof reuses the same URLs to
#: feed each page's JSON islands to the scripts that consume them.
STRICT_CSP_ROUTE_URLS: dict[str, str] = {
    "/": "/",
    "/queues": "/queues",
    "/queues/{queue:path}": "/queues/default",
    "/jobs": "/jobs",
    "/jobs/bulk-cancel": "/jobs/bulk-cancel?queue=default",
    "/jobs/{job_id}": f"/jobs/{_CSP_JOB_ID}",
    "/dead-letters": "/dead-letters",
    "/dead-letters/{dead_letter_id}": f"/dead-letters/{_CSP_DEAD_LETTER_ID}",
    "/history": "/history",
    "/insights": "/insights",
    "/workers": "/workers",
    "/workers/{worker_id}": f"/workers/{_CSP_WORKER_ID}",
    "/leader": "/leader",
    "/actors": "/actors",
    "/batches": "/batches",
    "/batches/{batch_id}": f"/batches/{_CSP_BATCH_ID}",
    "/workflows": "/workflows",
    "/workflows/{run_id}": f"/workflows/{_CSP_JOB_ID}",
    "/workflows/{run_a}/diff/{run_b}": f"/workflows/{_CSP_JOB_ID}/diff/{_CSP_JOB_ID}",
    "/schedules": "/schedules",
    "/rate-limits": "/rate-limits",
    "/reservations": "/reservations",
}


@pytest.fixture()
def strict_csp_admin_bundle(monkeypatch: pytest.MonkeyPatch) -> AdminBundle:
    """The admin bundle over the representative-rows pool.

    Exposed alongside the mounted app because the strict-CSP response
    contract proves its coverage from the router's own HTML route table, not
    from a hand-kept list that would go stale the first time a page is
    added. Every opt-in surface is switched on here, since the audit is about
    the response a page sends, not about which knobs a deployment turned on.
    """
    from taskq.dlq import DeadLetterEntry
    from taskq.web.admin import create_router

    from . import StubBackend, StubPool

    entry = DeadLetterEntry(
        dead_letter_id=UUID(_CSP_DEAD_LETTER_ID),
        source_job_id=UUID(_CSP_JOB_ID),
        source_attempt=1,
        source_finished_at=_CSP_ROW_TIME,
        actor="send_email",
        queue="default",
        error_class="ValueError",
        original_status="failed",
        dlq_reason="retries_exhausted",
        owner_kind="job",
        flow_id=None,
        step_key=None,
        has_batch_id=False,
        entered_at=_CSP_ROW_TIME,
        state="open",
    )
    # setdefault keeps the more specific fragments above ahead of the render
    # tier's shared ones without letting one overwrite the other.
    monkeypatch.setenv("TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL", "true")
    scripts = dict(_CSP_SCRIPTS)
    for fragment, answer in RENDER_ONLY_SCRIPTS.items():
        scripts.setdefault(fragment, answer)
    return create_router(
        StubPool(scripts=scripts),  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        backend=StubBackend(dead_letter_entries=[entry]),
    )


@pytest.fixture()
def strict_csp_admin_app(strict_csp_admin_bundle: AdminBundle) -> FastAPI:
    """The admin router mounted the way a host mounts it.

    The strict-CSP suites drive this app from both ends: the response
    contract parses what each route sends, and the runtime proof feeds the
    JSON islands those pages emit into the scripts that consume them.
    """
    from fastapi import FastAPI

    from taskq.web.admin import setup_admin_state

    app = FastAPI()
    setup_admin_state(app, strict_csp_admin_bundle)
    app.include_router(strict_csp_admin_bundle.router)
    return app


async def get_csrf_then_post(
    app: FastAPI,
    get_url: str,
    post_url: str,
    data: dict[str, str] | None = None,
) -> httpx.Response:
    """GET *get_url* for the CSRF cookie, then POST *post_url* with it.

    The action-endpoint suites grew identical copies of this round trip;
    this module is their single source. ``follow_redirects=False``
    keeps a 303 from masking the POST's real status, and the missing-cookie
    assertion fails loudly instead of posting without a token.
    """
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
        follow_redirects=False,
    ) as client:
        get_resp = await client.get(get_url)
        assert get_resp.status_code == 200
        csrf_token = get_resp.cookies.get("taskq_csrf_token", "")
        assert csrf_token, "GET must set the taskq_csrf_token cookie"
        return await client.post(post_url, data={"csrf_token": csrf_token, **(data or {})})


# ── Shared unreachable-Postgres pool and server-order boot ──────────────
#
# The admin's branded 503 is proven by making every checkout fail the way a
# stopped Postgres does, and the branded-page registration is proven by
# booting the app in a server's order: the lifespan scope delivered through
# ``app.__call__`` (``TestClient``'s context manager for sync tests,
# ``live_lifespan`` for ``httpx.ASGITransport`` ones). Both shapes are
# needed by more than one suite, so they live here once.


class UnreachablePgPool:
    """A pool whose every checkout fails the way a stopped Postgres does.

    asyncpg raises a connection error before any statement reaches the
    server: the failure the admin's branded 503 (and the machine routes'
    ``postgres_unavailable`` envelope) exists for.
    """

    class _Connection:
        async def __aenter__(self) -> None:
            import asyncpg.exceptions

            raise asyncpg.exceptions.ConnectionDoesNotExistError("server closed the connection")

        async def __aexit__(self, *args: object) -> None:
            pass

    def acquire(self, **kwargs: object) -> _Connection:
        return self._Connection()


class AlwaysExhaustedPool:
    """A pool double whose every checkout times out and records the bound."""

    def __init__(self, *, size: int = 4) -> None:
        self._size = size
        self.timeouts: list[float | None] = []

    def acquire(self, *, timeout: float | None = None) -> NoReturn:
        self.timeouts.append(timeout)
        raise TimeoutError("simulated pool exhaustion")

    def get_size(self) -> int:
        return self._size

    def get_idle_size(self) -> int:
        return 0


class FailAfterNCheckoutsPool:
    """Delegates checkouts ``1..fail_on-1`` to *inner* and times out from *fail_on* onward.

    With *fail_once*, only the ``fail_on``-th checkout times out and later
    checkouts delegate again: the shape for a failure the caller must survive
    (a post-commit NOTIFY whose timeout is swallowed and warned about, with
    the request's own follow-up reads still served).
    """

    def __init__(self, inner: asyncpg.Pool, *, fail_on: int, fail_once: bool = False) -> None:
        self._inner = inner
        self._fail_on = fail_on
        self._fail_once = fail_once
        self.calls = 0
        self.timeouts: list[float | None] = []

    def acquire(self, *, timeout: float | None = None) -> Any:
        self.calls += 1
        self.timeouts.append(timeout)
        should_fail = self.calls >= self._fail_on and (
            not self._fail_once or self.calls == self._fail_on
        )
        if should_fail:
            raise TimeoutError("simulated pool exhaustion")
        return self._inner.acquire(timeout=timeout)

    def release(self, conn: Any, **kwargs: Any) -> Any:
        return self._inner.release(conn, **kwargs)

    def get_size(self) -> int:
        return self._inner.get_size()

    def get_idle_size(self) -> int:
        return 0


def postgres_backend_for_pool(pool: Any, schema: str) -> PostgresBackend:
    """Build a real ``PostgresBackend`` backed by *pool* on *schema* using ``WorkerDeps``."""
    from datetime import timedelta

    from taskq.backend.clock import SystemClock
    from taskq.backend.postgres import PostgresBackend
    from taskq.settings import WorkerSettings
    from taskq.worker.deps import WorkerDeps

    settings = WorkerSettings.load(read_dotfiles=False)
    settings.schema_name = schema
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=pool,
        heartbeat_pool=pool,
        worker_pool=pool,
        notify_conn=None,
        leader_conn=None,
    )
    return PostgresBackend(
        deps=deps,
        clock=SystemClock(),
        cancellation_grace_period=timedelta(seconds=30),
        cleanup_grace_period=timedelta(seconds=60),
    )


@asynccontextmanager
async def live_lifespan(app: FastAPI) -> AsyncGenerator[None]:
    """Drive *app*'s ASGI lifespan scope through ``app.__call__``, held open.

    A real server (uvicorn) hands the app the ``lifespan`` scope before the
    host's lifespan body runs, so Starlette builds the middleware stack
    before the handlers ``setup_admin_state`` registers exist; driving the
    scope through ``app.__call__`` reproduces that boot order for
    ``httpx.ASGITransport`` tests, which never run a lifespan on their own
    (the way ``TestClient``'s context manager does for sync tests). The
    lifespan stays open across ``yield``: requests inside the ``async with``
    block execute against the live startup state, and the block's exit
    signals shutdown and awaits its completion, so the drive task ends
    deterministically on normal exit, a body failure, or cancellation -
    never mid-shutdown, and never after the test.
    """
    sent: list[dict[str, str]] = []
    shutdown_requested = asyncio.Event()
    startup_settled = asyncio.Event()

    async def receive() -> dict[str, str]:
        if not any(m["type"].startswith("lifespan.startup") for m in sent):
            return {"type": "lifespan.startup"}
        await shutdown_requested.wait()
        return {"type": "lifespan.shutdown"}

    async def send(message: dict[str, str]) -> None:
        sent.append(message)
        if message["type"].startswith("lifespan.startup."):
            startup_settled.set()

    async with asyncio.TaskGroup() as tg:
        drive = tg.create_task(
            app({"type": "lifespan", "asgi": {"version": "3.0"}, "state": {}}, receive, send)
        )
        # Startup must settle before the caller gets control. A lifespan that
        # fails sends lifespan.startup.failed first; a drive that dies before
        # sending anything cancels this wait through the TaskGroup, which
        # surfaces its error instead of parking the caller forever.
        await startup_settled.wait()
        if not any(m["type"] == "lifespan.startup.complete" for m in sent):
            # Starlette sends startup.failed and then re-raises the original
            # exception. Observe that drive without re-raising in the parent:
            # the TaskGroup owns its propagation. A drive that returns after
            # startup.failed without raising still fails loudly here.
            try:
                await drive
            except Exception as exc:
                startup_failure: Exception | None = exc
            else:
                startup_failure = None
            if startup_failure is None:
                raise AssertionError(f"the lifespan failed to start: {[m['type'] for m in sent]}")
        else:
            try:
                yield
            finally:
                # Signal shutdown and await the drive before anything else
                # propagates, so the app's teardown always runs and the TaskGroup
                # exit never has to cancel a still-running drive.
                shutdown_requested.set()
                await drive


# ── Shared real-PostgreSQL app/client helpers ───────────────────────────
#
# The real-PG admin suites mount the router the way a host does. These
# helpers are that construction, once: a suite that drives the served pages
# over a migrated schema should not grow its own copy of the mount, the CSRF
# round trip, or the audit-trail read its mutations are asserted on.


def request_for(app: FastAPI) -> Request:
    """A request bound to *app*, so a dependency resolves the app's own state."""
    from fastapi import Request

    return Request(scope={"type": "http", "app": app})


def deferred_bundle(**router_kwargs: Any) -> AdminBundle:
    """The router a host builds before its lifespan opens anything."""
    from taskq.web.admin import create_router

    return create_router(base_path="/admin", **router_kwargs)


def admin_app(pool: Any, schema: str, **router_kwargs: Any) -> FastAPI:
    """Build the admin app over *pool* exactly as a host mounts it.

    Environment stays the caller's business: a test that needs a different
    setting (such as disabling admin actions or enabling DLQ redrive) sets
    it before calling this helper because ``create_router`` loads
    ``TaskQSettings`` internally.
    """
    from fastapi import FastAPI

    from taskq.web.admin import create_router, setup_admin_state

    bundle = create_router(pool, schema=schema, **router_kwargs)
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix=bundle.base_path)
    return app


async def count_granted_access_exclusive_locks(
    conn: asyncpg.Connection, qualified_table: str
) -> int:
    """Granted ACCESS EXCLUSIVE rows on *qualified_table* in this database only.

    ``pg_locks`` is cluster-wide and every module database is cloned from the
    invocation's one template, so the same table carries the same OID in each
    sibling database: unscoped, another xdist worker's lock-holding test
    counts here too (the scope ``check_reclaim_visibility_risk`` already
    carries in production).
    """
    count = await conn.fetchval(
        "SELECT count(*) FROM pg_locks "
        "WHERE relation = $1::regclass "
        "AND mode = 'AccessExclusiveLock' AND granted "
        "AND database = (SELECT oid FROM pg_database WHERE datname = current_database())",
        qualified_table,
    )
    return int(count)


async def refresh_insights_live_workers(
    pool: asyncpg.Pool,
    schema: str,
    worker_ids: Sequence[UUID],
) -> None:
    """Heartbeat the insights fixtures' live workers by explicit ID.

    Carrying the seeded live worker IDs directly leaves any deliberately stale
    control worker untouched without depending on seed-timestamp heuristics.
    """
    if not worker_ids:
        return
    async with pool.acquire() as conn:
        await conn.execute(
            f'UPDATE "{schema}".workers SET last_seen_at = clock_timestamp() '  # noqa: S608  # Why: fixture-owned schema identifier; worker IDs are $1-bound.
            "WHERE id = ANY($1::uuid[])",
            list(worker_ids),
        )


# ── Nested progress doubles ──────────────────────────────────────────────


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
        self._queued: list[dict[str, Any]] = []
        self._message_ready = asyncio.Event()

    def queue_message(self, data: str) -> None:
        """Deliver one Redis message payload to the next ``get_message`` call."""
        self._queued.append({"type": "message", "data": data})
        self._message_ready.set()

    async def subscribe(self, channel: str | bytes) -> None:
        self.subscribed_channels.append(channel)
        self.subscribed.set()

    async def get_message(
        self,
        *,
        ignore_subscribe_messages: bool = True,
        timeout: float = 0,  # noqa: ASYNC109  # Why: mirrors redis-py PubSub.get_message's signature.
    ) -> dict[str, Any] | None:
        if not self._queued:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._message_ready.wait(), timeout=timeout)
        if not self._queued:
            return None
        message = self._queued.pop(0)
        if not self._queued:
            self._message_ready.clear()
        return message

    async def unsubscribe(self, channel: str | bytes) -> None:
        return None

    async def aclose(self) -> None:
        return None


class StubPubSubRedis:
    """Redis client double whose ``pubsub()`` answers one ``_ProgressPubSub``."""

    def __init__(self) -> None:
        self.pubsub_instance = _ProgressPubSub()

    def pubsub(self) -> _ProgressPubSub:
        return self.pubsub_instance


class TimeoutRecordingPool(_StubPool):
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


PROGRESS_JOB_ID = UUID("00000000-0000-0000-0000-000000000001")


def scripted_progress_pool(schema: str, *, progress_seq: int) -> _StubPool:
    """A pool answering one schema's progress read plus the render tier's pages.

    The progress statement is scripted with its schema qualifier, so a router
    serving another app's schema fails loudly instead of quietly answering this
    row. The fleet console's own reads are the shared render-tier scripts, so
    each app's ``GET /`` renders its empty fleet without inventing rows.
    """
    return _StubPool(
        scripts={
            **RENDER_ONLY_SCRIPTS,
            f'"{schema}".jobs WHERE id = $1': _StubRecord(
                {
                    "status": "running",
                    "progress_seq": progress_seq,
                    "progress_state": {"step": progress_seq},
                }
            ),
        }
    )


def legacy_wired_admin_app(
    pool: Any, schema: str, **router_kwargs: Any
) -> tuple[FastAPI, AdminBundle]:
    """Mount the admin router with the pre-``setup_admin_state`` wiring.

    Only the legacy un-namespaced ``app.state`` keys are populated (the shape
    ``docs/guides/upgrading.md`` keeps working), so ``app.state`` carries no
    TaskQ-namespaced state: whatever the admin's per-app caches do here, they
    do without the host having handed them over. Returns the app and the
    bundle it serves, since the bundle owns those caches.
    """
    from fastapi import FastAPI

    from taskq.web.admin import create_router

    bundle = create_router(pool, schema=schema, **router_kwargs)
    app = FastAPI()
    app.state.pg_pool = bundle.pg_pool
    app.state.schema = bundle.schema
    app.state.redis_client = bundle.redis_client
    app.state.templates = bundle.templates
    app.state.settings = bundle.settings
    app.state.base_path = bundle.base_path
    app.state.backend = bundle.backend
    app.include_router(bundle.router, prefix=bundle.base_path)
    return app, bundle


@dataclass(frozen=True)
class MountedAdminTopology:
    """One supported way a host serves the admin router.

    ``name`` labels the shape in test ids. ``base_path`` is the browser-visible
    prefix the router is told to render URLs for, ``root_path`` the ASGI root a
    reverse proxy adds ahead of it, and ``router_prefix`` where the router is
    actually mounted inside the app (the ``include_router`` prefix, or the
    sub-application's mount path). ``request_prefix`` is the path shape a
    ``TestClient`` must request for the routes to match; ``landing`` is the
    browser-visible URL of the mount's own root, which is where a refused
    mutation sends a caller to sign in.
    """

    name: str
    base_path: str
    root_path: str
    router_prefix: str
    request_prefix: str
    landing: str
    dedicated_sub_app: bool = False


#: Every topology the admin's request classification must work under: included
#: in the host app, included behind ``--root-path``, with an external prefix in
#: ``base_path`` for a stripping proxy, and mounted as a dedicated sub-app
#: (with and without ``--root-path``).
ADMIN_MOUNT_TOPOLOGIES: tuple[MountedAdminTopology, ...] = (
    MountedAdminTopology(
        name="included",
        base_path="/admin",
        root_path="",
        router_prefix="/admin",
        request_prefix="/admin",
        landing="/admin/",
    ),
    MountedAdminTopology(
        name="included-under-root-path",
        base_path="/admin",
        root_path="/edge",
        router_prefix="/admin",
        request_prefix="/admin",
        landing="/edge/admin/",
    ),
    MountedAdminTopology(
        name="external-prefix-in-base-path",
        base_path="/taskq/admin",
        root_path="/taskq",
        router_prefix="/admin",
        request_prefix="/admin",
        landing="/taskq/admin/",
    ),
    MountedAdminTopology(
        name="stripping-proxy",
        base_path="/edge/admin",
        root_path="",
        router_prefix="/admin",
        request_prefix="/admin",
        landing="/edge/admin/",
    ),
    MountedAdminTopology(
        name="dedicated-sub-app",
        base_path="/admin",
        root_path="",
        router_prefix="/admin",
        request_prefix="/admin",
        landing="/admin/",
        dedicated_sub_app=True,
    ),
    MountedAdminTopology(
        name="dedicated-sub-app-under-root-path",
        base_path="/admin",
        root_path="/edge",
        router_prefix="/admin",
        request_prefix="/edge/admin",
        landing="/edge/admin/",
        dedicated_sub_app=True,
    ),
)

#: ``ADMIN_MOUNT_TOPOLOGIES``' names, in matrix order.
ADMIN_MOUNT_TOPOLOGY_IDS: tuple[str, ...] = tuple(
    topology.name for topology in ADMIN_MOUNT_TOPOLOGIES
)


def mounted_admin_client(
    pool: Any, topology: MountedAdminTopology, **router_kwargs: Any
) -> TestClient:
    """A client for the admin router mounted as *topology* describes.

    The dedicated sub-application shape readies the sub-app by hand: a mounted
    app's lifespan does not run, so the host's lifespan performs
    ``setup_admin_state`` on the app its routes are actually served by.
    ``router_kwargs`` ride to ``create_router``.
    """
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from taskq.web.admin import create_router, setup_admin_state

    bundle = create_router(pool, base_path=topology.base_path, **router_kwargs)
    if topology.dedicated_sub_app:
        sub_app = FastAPI()
        sub_app.include_router(bundle.router)
        setup_admin_state(sub_app, bundle)
        app = FastAPI()
        app.mount(topology.router_prefix, sub_app)
    else:
        app = FastAPI()
        setup_admin_state(app, bundle)
        app.include_router(bundle.router, prefix=topology.router_prefix)
    return TestClient(
        app, root_path=topology.root_path, raise_server_exceptions=False, follow_redirects=False
    )


@asynccontextmanager
async def admin_client(app: FastAPI) -> AsyncGenerator[httpx.AsyncClient]:
    """An httpx client bound to *app* (redirects surfaced, not followed)."""
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        yield client


async def admin_csrf_token(pool: Any, schema: str) -> str:
    """Mint a CSRF token the way a browser does: one GET on a plain app."""
    async with admin_client(admin_app(pool, schema=schema)) as client:
        resp = await client.get("/queues")
        assert resp.status_code == 200
        token = client.cookies.get("taskq_csrf_token", "")
    assert token, "the queues page never minted a taskq_csrf_token cookie"
    return token


async def admin_audit_rows(pool: Any, schema: str, action: str) -> list[Any]:
    """The ``admin_audit`` rows one action recorded, oldest first.

    The audit trail's observable is the table itself (the admin UI exposes no
    read route for it), so a suite asserting on what an operator action
    recorded reads it through this one query instead of its own copy.
    """
    async with pool.acquire() as conn:
        return list(
            await conn.fetch(
                f'SELECT * FROM "{schema}".admin_audit WHERE action = $1 ORDER BY id',  # noqa: S608  # Why: fixture-owned schema identifier; the action is a $1 bind.
                action,
            )
        )


# ── The /queues capacity cell: one definition of its markup ──────────────
#
# The live queue-cap tests live in two modules (the admin page suite and the
# worker live-refresh suite); both assert the same rendered cell, so the
# matchers live here rather than as copies that drift with the template.

#: The draining badge, e.g. ``"2 draining"``, in the capacity cell.
QUEUE_DRAINING_BADGE_RE = re.compile(r"(\d+) draining</span>")


def queue_cap_cell_markup(cap: int) -> str:
    """The capacity cell's stored-cap markup for *cap*."""
    return f'title="Fleet-wide leased-slot cap for this queue">{cap}</span>'


async def render_queues_page(app: FastAPI) -> str:
    """GET ``/queues`` through *app* and return the rendered HTML."""
    async with admin_client(app) as client:
        response = await client.get("/queues")
    assert response.status_code == 200, response.text
    return response.text


# ── The pre-auth refusal page's branded minimal chrome ───────────────────
#
# The embedded-mount suites (the auth-boundary rerouting cases and the
# assembled-host journey) assert the same refusal contract, so the
# assertion lives here once: the page still reads as the portal, and
# carries nothing that would lead a refused caller back into the mount.


def assert_branded_minimal_chrome(html: str, *, base_path: str = "") -> None:
    """The refusal still reads as the portal, without the authenticated chrome."""
    prefix = base_path.rstrip("/")
    assert f"{prefix}/static/admin.css" in html, (
        "a minimal page still needs the portal's stylesheet"
    )
    assert f"{prefix}/static/chrome.js" in html, "the theme boot is not authenticated chrome"
    assert "data-theme-toggle" in html, "the dark-mode toggle stays available"
    assert "<nav" not in html, "the admin navigation leads only to pages that refuse this caller"
    assert f'href="{prefix}/"' not in html, "the brand must not link back into a refusing mount"
    assert "Sign out" not in html, "a signed-out caller has no session to end"
    assert "Back to Queues" not in html, "the dead-end CTA is hidden along with the nav"


# ── The workflow run page's script, driven under Node ────────────────────

_WORKFLOWS_PAGE_RUNTIME = _WEB_ADMIN_DIR / "workflows_page_runtime.js"
_WORKFLOWS_RUNTIME_RUN_ID = "018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f"
_WORKFLOWS_RUNTIME_BASE_PATH = "/mnt/app"
# A row key carrying a quote, closing bracket, and space: unescaped inside an
# attribute selector it throws SyntaxError in the browser and blinds live updates.
_WORKFLOWS_RUNTIME_HOSTILE_KEY = 'evil"] node'
_WORKFLOWS_RUNTIME_CSRF = "the-csrf-token"


def _render_workflow_detail_html() -> str:
    """Render the real ``workflow_detail.html`` template with representative data.

    Driving ``workflows.js`` against the real template output guarantees the
    DOM hooks (``data-wf="node-table"``, ``data-csrf``, ``#wf-panel``,
    ``[data-panel="key"]`` in the heading, ``#wf-graph-host``, confirm copy)
    cannot drift from the served page.
    """
    from types import SimpleNamespace

    from jinja2 import Environment, PackageLoader

    from taskq.web.admin._constants import (
        BADGE_CHIP_BASE,
        STATUS_CHIP_CLASSES,
        STATUS_TEXT_CLASSES,
    )

    env = Environment(autoescape=True, loader=PackageLoader("taskq.web", "templates"))
    env.globals["base_path"] = _WORKFLOWS_RUNTIME_BASE_PATH  # pyright: ignore[reportArgumentType]
    env.globals["poll_interval_ms"] = 2000  # pyright: ignore[reportArgumentType]
    env.globals["sso_logout_token"] = lambda: ""  # pyright: ignore[reportArgumentType]
    env.globals["status_chip_classes"] = STATUS_CHIP_CLASSES  # pyright: ignore[reportArgumentType]
    env.globals["status_text_classes"] = STATUS_TEXT_CLASSES  # pyright: ignore[reportArgumentType]
    env.globals["badge_chip_base"] = BADGE_CHIP_BASE  # pyright: ignore[reportArgumentType]

    node_keys = [
        "solo",
        _WORKFLOWS_RUNTIME_HOSTILE_KEY,
        "pruned",
        "done",
        "masked",
        "cut",
        "valueCut",
    ]
    nodes = [
        {
            "key": key,
            "job_id": f"job-{key}",
            "status": "running",
            "hold": False,
            "join_wait": False,
            "map_done": 0,
            "map_children": 0,
            "error_class": None,
            "deferral_label": None,
            "deadline_label": None,
        }
        for key in node_keys
    ]
    holds = [
        {
            "hold_id": "hold-1",
            "signal": "approve",
            "node": "solo",
            "epoch": 1,
            "status": "held",
            "reason": "operator review",
            "tool": None,
            "args": None,
            "expires_at": None,
            "resolved_at": None,
            "payload_schema": None,
            "is_timer": False,
            "timer_key": None,
            "timer_fired_by": None,
        }
    ]
    boot = {
        "runId": _WORKFLOWS_RUNTIME_RUN_ID,
        "basePath": _WORKFLOWS_RUNTIME_BASE_PATH,
        "mermaid": "graph TB",
        "state": {
            "seq": 0,
            "run_id": _WORKFLOWS_RUNTIME_RUN_ID,
            "status": "running",
            "root_status": "running",
            "map_done": 0,
            "map_children": 0,
            "nodes": [
                {
                    "key": key,
                    "status": "running",
                    "error_class": None,
                    "hold": False,
                    "map_done": 0,
                    "map_children": 0,
                    "deferral_label": None,
                    "deadline_label": None,
                }
                for key in ("solo", _WORKFLOWS_RUNTIME_HOSTILE_KEY)
            ],
        },
        "streamUrl": f"{_WORKFLOWS_RUNTIME_BASE_PATH}/api/runs/{_WORKFLOWS_RUNTIME_RUN_ID}/stream",
    }
    run = SimpleNamespace(
        run_id=_WORKFLOWS_RUNTIME_RUN_ID,
        workflow="demo_flow",
        root_status="running",
        root_map_children=0,
        root_map_done=0,
        cancel_requested_at=None,
        created_at="2026-09-27T12:00:00Z",
        finished_at=None,
        parent_flow_id=None,
        child_flows=[],
    )
    return env.get_template("workflow_detail.html").render(
        run=run,
        installed=True,
        derived="running",
        refusal_banner=None,
        nodes=nodes,
        holds=holds,
        events=[],
        boot=boot,
        csrf_token=_WORKFLOWS_RUNTIME_CSRF,
        actions_enabled=True,
        realtime_mode="polling",
        mode_label="polling mode",
        suppress_refresh=True,
    )


@cache
def _workflows_page_runtime_report(*, disallow_codegen: bool) -> dict[str, Any]:
    """What ``workflows.js`` did against the rendered ``workflow_detail.html`` in jsdom.

    The harness runs the real static script against the real Jinja-rendered
    template inside a ``jsdom`` window and reports the listeners it fired,
    the text/classes/URLs it wrote, and every ``innerHTML`` assignment it made.
    It is memoised because the report is a deterministic function of the
    shipped script and template: both owning suites assert their own facts from
    that one run.
    """
    node = shutil.which("node")
    if node is None:
        if os.environ.get("CI"):
            pytest.fail(
                "node is not on PATH in CI: the run page's behavioural proof would skip "
                "silently; the workflow's setup-node step is missing or broken"
            )
        pytest.skip("the run page's script is driven under Node")
    if not (_REPO_ROOT / "node_modules" / "jsdom").exists():
        pytest.fail(
            "node_modules/jsdom is not installed; run `npm ci` in the repository root "
            "before running the workflow page JS runtime tests"
        )
    payload = json.dumps(
        {
            "html": _render_workflow_detail_html(),
            "runId": _WORKFLOWS_RUNTIME_RUN_ID,
            "basePath": _WORKFLOWS_RUNTIME_BASE_PATH,
            "hostileKey": _WORKFLOWS_RUNTIME_HOSTILE_KEY,
        }
    )
    command = [node]
    if disallow_codegen:
        command.append("--disallow-code-generation-from-strings")
    command.append(str(_WORKFLOWS_PAGE_RUNTIME))
    result = subprocess.run(  # noqa: S603  # Why: fixed argv, no shell; the harness path is this module's own constant.
        command,
        input=payload,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=30,
    )
    assert result.returncode == 0, (
        f"the run page harness exited {result.returncode}\n{result.stderr}"
    )
    report: dict[str, Any] = json.loads(result.stdout)
    # A stage that threw is reported, never swallowed: name what blew up before
    # any assertion on the scenario's outcome.
    assert report["errors"] == [], json.dumps(report["errors"], indent=2)
    facts = report["result"]
    # The JSON boundary narrows here; the facts dict is the harness's contract.
    assert isinstance(facts, dict), report
    return facts


def workflows_page_runtime_report() -> dict[str, Any]:
    return _workflows_page_runtime_report(disallow_codegen=False)


def workflows_page_runtime_report_no_codegen() -> dict[str, Any]:
    return _workflows_page_runtime_report(disallow_codegen=True)
