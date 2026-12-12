"""One browser's end-to-end journey through the assembled embedded host.

The embedding is booted through the production entry points - host routes
and handlers, ``create_router`` → ``setup_admin_state`` →
``include_router`` / ``parent.mount`` → ``teardown_admin_state`` - and one
browser walks every seam in order: the anonymous login hand-off, the
refusal page and the static assets it loads, the signed-in operator's
shared combobox under a strict host CSP, and the mid-session expiry an
``admin.js`` poll meets. The built-in SSO session dependency's verdicts
are mounted for real, and the shutdown half of the wiring restores the
host after real traffic.

The mounted sub-application journeys assemble the slices a real host
combines: a ``parent.mount`` topology serving no workflow surface under a
host ``style-src 'self'`` policy with post-auth guards of its own, and the
enabled flow progress stream whose dependency chain runs before it opens
and whose session verifier ends it without leaking a permit.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, PlainTextResponse
from fastapi.testclient import TestClient
from starlette.exceptions import HTTPException as StarletteHTTPException

import taskq.web._sse_limit as _sse_limit_mod
from taskq._ids import new_uuid
from taskq.testing.assertions import wait_for_condition
from taskq.web._sse_limit import ADMIN_SSE_BUDGET_KEY
from taskq.web.admin import create_router, get_principal, setup_admin_state, teardown_admin_state
from taskq.web.admin._state import (  # pyright: ignore[reportPrivateUsage]  # Why: the canonical state-key inventory is the shutdown contract the teardown journey pins; it is not a public surface.
    _ADMIN_STATE_ATTRS,
)
from tests._sse_asgi import open_sse_stream as _open_stream_status

from . import ServedPage, StubAcquireContext, _StubPool
from ._fixtures import assert_branded_minimal_chrome
from .test_security_headers import _AppendHostCsp, _CspResponseAudit, _response_violations
from .test_workflow_streams import (
    _assert_flow_stream_permits_released,
    _record_listener_lifecycle,
    _SizedWorkflowReadDatabase,
)

pytestmark = [pytest.mark.fastapi]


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


class _PostAuthTenantGuard:
    """The host's own post-auth guard: it counts its runs so a leg can prove
    a surface never reached it, and refuses the tenancy it will not serve.
    Flipping ``serves_tenant`` between requests stands in for the wall clock
    and the tenant directory a real guard consults."""

    def __init__(self) -> None:
        self.serves_tenant = True
        self.calls = 0

    async def __call__(self, request: Request) -> None:
        self.calls += 1
        if not self.serves_tenant:
            raise HTTPException(status_code=403, detail="tenant not served")


#: The host policy for a deployment that ships no inline styles: the guide's
#: strict non-workflow answer, which every page the mount serves must survive.
_HOST_STRICT_STYLE_CSP = "script-src 'self'; style-src 'self'; style-src-attr 'unsafe-inline'"

#: The opening of the held-slots listing the reservations page reads — the
#: same statement the render-tier scripts key on, overridden here with a
#: run-coupled hold for the dead-link leg.
_HELD_SLOTS_FRAGMENT = "SELECT rs.bucket_name, rs.slot_index, rs.job_id, rs.held_by_worker_id"


def _add_host_routes(app: FastAPI) -> dict[type[Exception], Any]:
    """The host's own surface beside the mount: a login page, a home page, and
    a sibling route whose failures the host answers itself. Returns the
    handler table as registered, so a journey can prove the shutdown restores
    exactly it and nothing of the admin's.
    """

    def host_http_handler(_request: Request, _exc: StarletteHTTPException) -> PlainTextResponse:
        return PlainTextResponse("the host's own answer", status_code=418)

    app.add_exception_handler(StarletteHTTPException, host_http_handler)

    @app.get("/login")
    async def host_login() -> HTMLResponse:  # pyright: ignore[reportUnusedFunction]  # Why: registered through the FastAPI decorator, which pyright cannot see.
        return HTMLResponse("<html><body><form>sign in</form></body></html>")

    @app.get("/home")
    async def host_home() -> HTMLResponse:  # pyright: ignore[reportUnusedFunction]  # Why: registered through the FastAPI decorator, which pyright cannot see.
        return HTMLResponse("<html><body>the host's home page</body></html>")

    @app.get("/host/teapot")
    async def host_teapot() -> None:  # pyright: ignore[reportUnusedFunction]  # Why: registered through the FastAPI decorator, which pyright cannot see.
        raise StarletteHTTPException(status_code=418, detail="teapot")

    return dict(app.exception_handlers)


def _assembled_embedded_host(
    auth: _HostAuthDependency,
    pool: _StubPool,
) -> _AssembledHost:
    """A real host FastAPI app with the admin mounted the way the docs embed it.

    Host routes and a host exception handler live beside the mount; the admin
    bundle is built through ``create_router``, published through
    ``setup_admin_state``, and included at ``/admin`` — the same three
    production entry points the admin UI guide documents. No helper below
    reaches past them.
    """
    app = FastAPI()
    host_handlers = _add_host_routes(app)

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


def _mounted_admin_host(
    auth: Any,
    pool: Any,
    **router_kwargs: Any,
) -> tuple[FastAPI, FastAPI]:
    """The dedicated sub-application topology the admin UI guide documents.

    The bundle is built through ``create_router``, published with
    ``setup_admin_state`` on the sub-app whose routes serve it (a mounted
    app's lifespan never runs), and the sub-app is mounted on the host at
    ``/admin`` — the host's own routes and handlers beside it. Returns both
    apps: the host drives every request; the sub-app owns the state the
    admin's routes resolve.
    """
    sub_app = FastAPI()
    bundle = create_router(
        pool,  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        auth_dependency=auth,
        base_path="/admin",
        login_url="/login",
        login_next_param="next",
        home_url="/home",
        **router_kwargs,
    )
    setup_admin_state(sub_app, bundle)
    sub_app.include_router(bundle.router)

    host = FastAPI()
    _add_host_routes(host)
    host.mount("/admin", sub_app)
    return host, sub_app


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
    assert_branded_minimal_chrome(refused.text, base_path="/admin")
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

    checkouts_after_page = pool.checkouts
    assert checkouts_after_page > 0, "the signed-in dynamic page must check out from the pool"
    violations = _response_violations(
        client, "/admin/history", page, {}, static_prefix="/admin/static/"
    )
    assert violations == [], "\n".join(violations)
    assert pool.checkouts == checkouts_after_page, (
        "fetching every /admin/static/* script must never check out from the pool"
    )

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
    assert_branded_minimal_chrome(refused.text, base_path="/admin")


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


# ── The mounted sub-application journeys ─────────────────────────────────
#
# The dedicated sub-application shape (`parent.mount("/admin", sub_app)`)
# combined with the host's own strict style policy, post-auth guards, and the
# workflow-surface switch: the seams only a host that combines them can
# observe, driven over real ASGI requests.


async def test_a_job_queue_only_mount_walks_a_browser_through_the_strict_csp_host() -> None:
    """The mounted job-queue-only host, walked in one browser.

    The anonymous navigation is handed to the host's login route carrying the
    page it asked for — never the mount doubled into itself; a mutating POST
    keeps the refusal page whose sign-in link lands on the mount root; the
    stylesheet that page needs answers without an auth call or a checkout;
    the signed-in pages carry the host's strict style policy beside TaskQ's
    framing policy with zero inline styles, the HTMX config meta, and no
    workflow surface; and a tenancy refusal after authentication renders the
    full admin chrome, while the host's own sibling route keeps its own
    handler.
    """
    auth = _HostAuthDependency()
    guard = _PostAuthTenantGuard()
    pool = _CountingCheckoutsPool()
    host, _sub_app = _mounted_admin_host(
        auth,
        pool,
        dependencies=[Depends(guard)],
        enable_workflows=False,
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=_AppendHostCsp(host, policy=_HOST_STRICT_STYLE_CSP)),
        base_url="http://test",
    ) as client:
        # The anonymous navigation: the login hand-off, with the page — not
        # the mount — as the return path.
        anonymous = await client.get(
            "/admin/history?status=failed", headers={"Accept": "text/html"}
        )
        assert anonymous.status_code == 302
        location = urlsplit(anonymous.headers["location"])
        assert (location.path, parse_qs(location.query)) == (
            "/login",
            {"next": ["/admin/history?status=failed"]},
        ), "the return path must be the requested page, never a doubled mount"
        assert anonymous.headers["cache-control"] == "no-store"

        # A mutating POST: the refusal page, whose sign-in link carries the
        # mount root rather than the mount doubled into itself.
        refused_post = await client.post(
            "/admin/queues/default/pause", headers={"Accept": "text/html"}
        )
        assert refused_post.status_code == 401
        assert refused_post.headers["cache-control"] == "no-store"
        assert 'href="/login?next=%2Fadmin%2F"' in refused_post.text, (
            "a refused mutation signs in to the mount root, not the doubled mount"
        )
        assert "/admin/admin/" not in refused_post.text

        # The stylesheet that refusal page loads answers bare: no auth call,
        # no post-auth guard, no checkout.
        auth_calls = auth.calls
        guard_calls = guard.calls
        checkouts = pool.checkouts
        stylesheet = await client.get("/admin/static/admin.css")
        assert stylesheet.status_code == 200
        assert (auth.calls, guard.calls) == (auth_calls, guard_calls), (
            "a static asset runs no dependency"
        )
        assert pool.checkouts == checkouts, "a static asset never checks out"

        # Signed in: the queues page under the host's strict style policy.
        auth.verdict = "allow"
        page = await client.get("/admin/queues", headers={"Accept": "text/html"})
        assert page.status_code == 200, page.text[:200]
        policies = page.headers.get_list("content-security-policy")
        assert _HOST_STRICT_STYLE_CSP in policies, (
            f"the host's strict style policy is missing: {policies}"
        )
        assert "frame-ancestors 'none'" in policies, (
            f"TaskQ's framing policy was replaced by the host's: {policies}"
        )
        audit = _CspResponseAudit()
        audit.feed(page.text)
        audit.close()
        assert audit.style_elements == 0, "a strict host style-src 'self' blocks inline <style>"
        assert (
            audit.htmx_config is not None
            and audit.htmx_config.get("includeIndicatorStyles") is False
        ), f"the page must disable HTMX's indicator style injection: {audit.htmx_config_raw}"
        assert "<nav" in page.text, "the signed-in operator keeps the full admin chrome"
        assert "/admin/workflows" not in page.text, (
            "a workflows-disabled mount renders no dead workflow link"
        )

        # The reservations page names a run-coupled hold without linking the
        # run page that no longer exists. The census row is what makes the
        # page render its tables at all; the hold row is what the run
        # reference renders from.
        run_id = new_uuid()
        pool.scripts["AS free_count"] = [
            {
                "bucket_name": "tenant-lock",
                "held_count": 1,
                "free_count": 0,
                "total_slots": 1,
            }
        ]
        pool.scripts[_HELD_SLOTS_FRAGMENT] = [
            {
                "bucket_name": "tenant-lock",
                "slot_index": 0,
                "job_id": run_id,
                "held_by_worker_id": None,
                "lease_expires_at": None,
                "acquired_at": datetime.now(UTC) - timedelta(minutes=3),
                "workflow": "tenant_ingest",
                "root_status": "running",
            }
        ]
        reservations = await client.get("/admin/reservations", headers={"Accept": "text/html"})
        assert reservations.status_code == 200, reservations.text[:200]
        assert str(run_id) in reservations.text, "the hold still names the run it excludes"
        assert f'href="/admin/workflows/{run_id}"' not in reservations.text, (
            "the run reference must not link the unregistered run page"
        )

        # A post-auth tenancy refusal: the full authenticated chrome minus the
        # hidden Workflows tab, with the framing and CSP headers intact.
        guard.serves_tenant = False
        tenant_refused = await client.get("/admin/history", headers={"Accept": "text/html"})
        assert tenant_refused.status_code == 403
        assert "Access denied" in tenant_refused.text
        refusal_policies = tenant_refused.headers.get_list("content-security-policy")
        assert _HOST_STRICT_STYLE_CSP in refusal_policies, refusal_policies
        assert "frame-ancestors 'none'" in refusal_policies, refusal_policies
        assert tenant_refused.headers["x-frame-options"] == "DENY"
        assert "<nav" in tenant_refused.text, (
            "a post-auth refusal renders the authenticated chrome, not the minimal one"
        )
        assert "Back to Queues" in tenant_refused.text
        assert "/admin/workflows" not in tenant_refused.text, (
            "the hidden Workflows tab stays hidden on the error page"
        )

        # The host's own sibling route keeps its own handler throughout.
        host_answer = await client.get("/host/teapot")
        assert (host_answer.status_code, host_answer.text) == (418, "the host's own answer"), (
            "the journey never touches the host's own dispatch outside the mount"
        )


async def test_the_disabled_workflow_surface_refuses_without_touching_the_host(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The unregistered workflow paths answer 404 while the SSE budget is
    exhausted: a surface that took a permit first would answer 503, so a 404
    here proves the refusal precedes acquisition. The unmounted paths run no
    dependency and never check out from the pool, the disabled holds feed
    refuses in its handler before any permit or pool probe, and the per-job
    poll-state route beside them still runs its whole chain — auth, the
    host's post-auth guard, the caches, the handler.
    """
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "1")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})  # pyright: ignore[reportPrivateUsage]  # Why: a fresh one-permit budget is what makes any disabled-surface acquisition observable.
    auth = _HostAuthDependency()
    guard = _PostAuthTenantGuard()
    pool = _CountingCheckoutsPool()
    host, _sub_app = _mounted_admin_host(
        auth,
        pool,
        dependencies=[Depends(guard)],
        enable_workflows=False,
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=host), base_url="http://test"
    ) as client:
        semaphore = _sse_limit_mod._semaphore(ADMIN_SSE_BUDGET_KEY, 1)  # pyright: ignore[reportPrivateUsage]  # Why: holding the sole permit makes any disabled-surface acquisition observable as a 503.
        await semaphore.acquire()
        try:
            auth.verdict = "allow"
            run_id = new_uuid()
            flow_id = new_uuid()
            checkouts = pool.checkouts
            auth_calls = auth.calls
            guard_calls = guard.calls

            page_404 = await client.get("/admin/workflows", headers={"Accept": "text/html"})
            assert page_404.status_code == 404
            assert "TaskQ Admin" in page_404.text, (
                "the unmounted page must be answered by the admin's error boundary"
            )
            for response in (
                await client.post(f"/admin/api/runs/{run_id}/cancel"),
                await client.get(f"/admin/api/flow/{flow_id}/progress/stream"),
            ):
                assert response.status_code == 404, f"{response.request.url}: {response.text}"
                assert "detail" in response.json(), "a machine route keeps its JSON shape"

            assert pool.checkouts == checkouts, "the unmounted surfaces never check out"
            assert (auth.calls, guard.calls) == (auth_calls, guard_calls), (
                "an unmounted path runs no dependency"
            )

            # The holds feed is a registered route whose handler refuses the
            # disabled topic before any pool probe or permit: still a 404 —
            # never the 503 a permit acquisition would answer — with the sole
            # budget permit held above.
            holds_404 = await client.get("/admin/sse/holds")
            assert holds_404.status_code == 404
            assert "disabled" in holds_404.json()["detail"]
            assert pool.checkouts == checkouts, "the disabled feed never checks out"
        finally:
            semaphore.release()

        # The per-job poll-state route is not workflow surface: with the guard
        # allowing, its whole chain runs and the handler answers its own
        # not-found (the job row is unscripted); with the guard refusing, the
        # refusal wins before the handler could ever check out.
        pool.scripts["SELECT progress_state, progress_seq, status FROM"] = None
        auth.verdict = "allow"
        job_id = new_uuid()
        state = await client.get(f"/admin/jobs/api/job/{job_id}/state")
        assert state.status_code == 404, state.text
        assert state.json() == {"detail": "job not found"}, "the handler answered its own read"
        assert pool.checkouts > checkouts, "the handler checked out to answer"

        checkouts_before_guard = pool.checkouts
        guard.serves_tenant = False
        guarded = await client.get(f"/admin/jobs/api/job/{job_id}/state")
        assert guarded.status_code == 403, "the host's post-auth guard must reach the nested route"
        assert pool.checkouts == checkouts_before_guard, (
            "a refusing guard answers before any cache or pool work"
        )


async def test_the_flow_stream_runs_the_mounted_dependency_chain_and_revokes_cleanly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The enabled workflow surface's stream, through the mounted host.

    The flow progress stream executes the host's auth and post-auth
    dependencies before it opens (the splice reaches the SSE routes, and the
    guard reads the principal the auth stage captured), delivers its display
    and progress frames while the session is valid, and when the session
    verifier revokes the session the stream ends on its own — LISTEN consumer
    stopped, every permit handed back.
    """
    import taskq.workflows._progress_read as progress_read_mod
    from taskq.workflows.engine import render_workflow_sql

    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "1")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})  # pyright: ignore[reportPrivateUsage]  # Why: a fresh one-permit budget is what the release assertion reads.

    session: dict[str, bool] = {"valid": True}
    chain: list[str] = []
    seen: dict[str, object] = {}

    async def _auth_dependency(request: Request) -> dict[str, str]:
        chain.append("auth")
        if not session["valid"]:
            raise HTTPException(status_code=401, detail="session expired")
        return {"sub": "operator@example.com"}

    async def _verifier(request: Request) -> bool:
        return bool(session["valid"])

    _auth_dependency.session_verifier = _verifier  # pyright: ignore[reportFunctionMemberAccess]  # Why: the attribute create_auth_dependency attaches; an arbitrary host dependency carries it the same way.

    async def _post_auth_dependency(request: Request) -> None:
        seen["principal"] = get_principal(request)
        chain.append("post-auth")

    # The real progress generator, at a poll cadence the test can wait for,
    # marked where the route opens it: the ordering observable is the route's
    # own dependency chain, not the generator's internals.
    real_generator = progress_read_mod.progress_stream_generator

    def _recording_fast_poll_generator(*args: Any, **kwargs: Any) -> Any:
        kwargs["poll_s"] = 0.01
        chain.append("stream-opened")
        return real_generator(*args, **kwargs)

    monkeypatch.setattr(
        progress_read_mod, "progress_stream_generator", _recording_fast_poll_generator
    )
    lifecycle = _record_listener_lifecycle(monkeypatch)

    wsql = render_workflow_sql("taskq")
    flow_id = new_uuid()
    database = _SizedWorkflowReadDatabase(
        wsql,
        nodes=[{"id": "node-1", "status": "running"}],
        events=[
            {
                "seq": seq,
                "node_id": "node-1",
                "flow_id": str(flow_id),
                "class": "user",
                "kind": "wf.node.progress",
                "payload": {"pct": 10 * seq},
                "emitted_at": None,
            }
            for seq in (1, 2)
        ],
    )
    host, sub_app = _mounted_admin_host(
        _auth_dependency,
        database,
        dependencies=[Depends(_post_auth_dependency)],
        enable_workflows=True,
    )

    frames: list[str] = []
    hold = asyncio.Event()
    opened = asyncio.Event()
    stream = asyncio.create_task(
        _open_stream_status(
            host,
            f"/admin/api/flow/{flow_id}/progress/stream",
            hold_until=hold,
            opened=opened,
            frames=frames,
            timeout=10.0,
        )
    )
    try:
        await asyncio.wait_for(opened.wait(), timeout=5.0)
        await wait_for_condition(
            lambda: sum("event: progress" in chunk for chunk in frames) >= 2,
            description="the mounted stream delivered its progress frames",
            timeout=5.0,
        )
        assert chain == ["auth", "post-auth", "stream-opened"], (
            f"the stream must run auth, then the post-auth guard, before it opens: {chain}"
        )
        assert seen["principal"] == {"sub": "operator@example.com"}, (
            "the post-auth guard reads the principal the auth stage captured"
        )

        session["valid"] = False
        assert await asyncio.wait_for(stream, timeout=5.0) == 200, (
            "the revoked stream ended on its own instead of holding the mount open"
        )
    finally:
        hold.set()
        if not stream.done():
            stream.cancel()
            with contextlib.suppress(BaseException):
                await stream

    body = "".join(frames)
    assert "event: display" in body, f"the stream must open with its display frame: {body!r}"
    assert lifecycle.count("started") == 1
    assert lifecycle.count("stopped") == 1, (
        f"the revoked stream's LISTEN consumer was not stopped deterministically: {lifecycle}"
    )
    _assert_flow_stream_permits_released(sub_app)
