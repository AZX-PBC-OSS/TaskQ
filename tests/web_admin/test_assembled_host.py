"""One browser's end-to-end journey through the assembled embedded host.

The embedding is booted through the production entry points - host routes
and handlers, ``create_router`` → ``setup_admin_state`` →
``include_router`` → ``teardown_admin_state`` - and one browser walks every
seam in order: the anonymous login hand-off, the refusal page and the
static assets it loads, the signed-in operator's shared combobox under a
strict host CSP, and the mid-session expiry an ``admin.js`` poll meets.
The built-in SSO session dependency's verdicts are mounted for real, and
the shutdown half of the wiring restores the host after real traffic.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, PlainTextResponse
from fastapi.testclient import TestClient
from starlette.exceptions import HTTPException as StarletteHTTPException

from taskq.web.admin import create_router, setup_admin_state, teardown_admin_state
from taskq.web.admin._state import (  # pyright: ignore[reportPrivateUsage]  # Why: the canonical state-key inventory is the shutdown contract the teardown journey pins; it is not a public surface.
    _ADMIN_STATE_ATTRS,
)

from . import ServedPage, StubAcquireContext, _StubPool
from ._fixtures import assert_branded_minimal_chrome
from .test_security_headers import _AppendHostCsp, _CspResponseAudit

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
    assert_branded_minimal_chrome(refused.text)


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
