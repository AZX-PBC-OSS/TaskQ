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
import re
from collections.abc import AsyncGenerator, Callable, Generator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any, NoReturn

import httpx
import pytest
import structlog
import structlog.types

if TYPE_CHECKING:
    import asyncpg
    from fastapi import FastAPI

    from taskq.backend.postgres import PostgresBackend
    from taskq.web.admin import AdminBundle

from . import StubBackend as _StubBackend
from . import StubPool as _StubPool

_WEB_ADMIN_DIR = Path(__file__).resolve().parent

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
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from taskq.web.admin import create_router, setup_admin_state

    def _factory(*, pool: Any | None = None, **router_kwargs: object) -> TestClient:
        bundle = create_router(
            stub_pool if pool is None else pool,
            **router_kwargs,
        )
        app = FastAPI()
        setup_admin_state(app, bundle)
        app.include_router(bundle.router)
        return TestClient(app)

    return _factory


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
    """Delegates checkouts ``1..fail_on-1`` to *inner* and times out from *fail_on* onward."""

    def __init__(self, inner: asyncpg.Pool, *, fail_on: int) -> None:
        self._inner = inner
        self._fail_on = fail_on
        self.calls = 0
        self.timeouts: list[float | None] = []

    def acquire(self, *, timeout: float | None = None) -> Any:
        self.calls += 1
        self.timeouts.append(timeout)
        if self.calls >= self._fail_on:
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
