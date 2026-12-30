"""The admin mount's refusals and hand-offs at the authentication boundary.

Covers:
- Bodiless HTTP semantics inside the mount: a redirect, ``204`` or ``304``
  raised anywhere in the mount passes through unrendered, with the caller's
  own headers intact
- The chrome a rendered refusal carries: a caller that never completed
  authentication sees the portal's brand and minimal styling, while an
  authenticated caller (or a mount without an auth dependency) keeps the
  full admin chrome
- Embedded-host auth rerouting: a pre-auth ``401`` hands a browser
  navigation to the host's login route (or answers an htmx poll with
  ``HX-Redirect``), a ``403`` offers the host home page instead of the
  IdP, and the return-to path is derived from the ASGI request itself,
  never a caller-supplied header
- The loop guards: a login or home URL that targets the refused page
  itself is suppressed rather than followed, including a caller's own
  ``HX-Redirect``
"""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient
from starlette.routing import NoMatchFound

from taskq._ids import new_uuid
from taskq.web.admin import create_router, setup_admin_state
from taskq.web.admin._auth_redirect import (
    AuthRedirects,
    request_route_path,
    resolve_app_mount_prefix,
)
from taskq.web.admin.auth import (  # pyright: ignore[reportPrivateUsage]  # Why: a real auth dependency arms this per-request logout token, so a test dependency arms it the same way to keep the sign-out assertions non-vacuous.
    _session as _sso_session,
)

from . import _StubPool
from ._fixtures import (
    ADMIN_MOUNT_TOPOLOGIES,
    ADMIN_MOUNT_TOPOLOGY_IDS,
    MountedAdminTopology,
    assert_branded_minimal_chrome,
    mounted_admin_client,
)

pytestmark = [pytest.mark.fastapi]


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


async def _body_limit_refusal(_request: Request) -> None:
    """A body-limit refusal whose detail carries the router's structured envelope."""
    raise HTTPException(
        status_code=413,
        detail={
            "error": "payload_too_large",
            "detail": "request body exceeds the configured limit",
            "max_body_bytes": 16_384,
        },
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
    assert_branded_minimal_chrome(response.text)


def test_a_pre_auth_403_renders_branded_minimal_chrome(monkeypatch: pytest.MonkeyPatch) -> None:
    response = _client_authenticated_by(_forbidden_with_a_live_session, monkeypatch).get(
        "/queues", headers={"Accept": "text/html"}
    )

    assert response.status_code == 403
    assert response.headers["cache-control"] == "no-store"
    assert '<meta http-equiv="refresh"' not in response.text
    assert_branded_minimal_chrome(response.text)


def test_a_refusal_page_renders_nested_mapping_detail(monkeypatch: pytest.MonkeyPatch) -> None:
    response = _client_authenticated_by(_body_limit_refusal, monkeypatch).get(
        "/queues", headers={"Accept": "text/html"}
    )

    assert response.status_code == 413
    assert "request body exceeds the configured limit" in response.text
    assert "max_body_bytes" not in response.text
    assert "{'error'" not in response.text
    assert "{&#39;error&#39;" not in response.text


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
    assert_branded_minimal_chrome(response.text)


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


@pytest.mark.parametrize(
    ("path", "root_path", "headers", "expected"),
    [
        pytest.param("/admin/queues", "", [(b"host", b"test")], "/admin/queues", id="plain"),
        pytest.param(
            "/admin/a?b#c\\d",
            "",
            [(b"host", b"test")],
            "/admin/a%3Fb%23c%5Cd",
            id="starlette-escaped-delimiters",
        ),
        pytest.param("//evil/admin", "", [], "/%2Fevil/admin", id="leading-double-slash-no-host"),
        pytest.param(
            "/edge/admin/queues",
            "/edge",
            [(b"host", b"test")],
            "/admin/queues",
            id="root-path-stripped",
        ),
        pytest.param("/edge", "/edge", [(b"host", b"test")], "", id="exact-root-path"),
        pytest.param(
            "/edgeology/admin/queues",
            "/edge",
            [(b"host", b"test")],
            "/edgeology/admin/queues",
            id="sibling-prefix-not-stripped",
        ),
    ],
)
def test_request_route_path_survives_undecodable_query_bytes(
    path: str,
    root_path: str,
    headers: list[tuple[bytes, bytes]],
    expected: str,
) -> None:
    """Undecodable query bytes must not break route-path extraction or diverge
    from Starlette's URL path escaping and ``root_path`` segment rules."""
    base_scope: dict[str, Any] = {
        "type": "http",
        "method": "GET",
        "path": path,
        "root_path": root_path,
        "headers": headers,
    }
    valid_request = Request({**base_scope, "query_string": b"a=1"})
    invalid_request = Request({**base_scope, "query_string": b"a=\xff"})

    assert request_route_path(valid_request) == expected
    assert request_route_path(invalid_request) == expected


def test_auth_redirects_survive_undecodable_query_bytes() -> None:
    """Undecodable query bytes drop ``return_to`` on sign-in targets and keep
    self-target loop suppression working for both ``login_url`` and ``home_url``."""
    redirects = AuthRedirects.validated(
        login_url="/login", login_next_param="next", home_url="/home", base_path="/admin"
    )
    admin_request = Request(
        {
            "type": "http",
            "method": "GET",
            "path": "/admin/queues",
            "root_path": "",
            "headers": [(b"host", b"test")],
            "query_string": b"a=\xff",
        }
    )
    login_self_request = Request(
        {
            "type": "http",
            "method": "GET",
            "path": "/login",
            "root_path": "",
            "headers": [(b"host", b"test")],
            "query_string": b"a=\xff",
        }
    )
    home_self_request = Request(
        {
            "type": "http",
            "method": "GET",
            "path": "/home",
            "root_path": "",
            "headers": [(b"host", b"test")],
            "query_string": b"a=\xff",
        }
    )

    assert redirects.sign_in_target(admin_request) == "/login"
    assert redirects.home_target(admin_request) == "/home"
    assert redirects.sign_in_target(login_self_request) is None
    assert redirects.home_target(home_self_request) is None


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
    assert_branded_minimal_chrome(response.text, base_path="/admin")


def test_a_self_targeting_login_url_suppresses_a_caller_htmx_redirect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A caller header must not reintroduce the loop the target guard suppressed."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        _StubPool(),
        auth_dependency=_unauthorized_with_a_live_session,
        base_path="/admin",
        login_url="/admin/login",
    )
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")

    @app.get("/admin/login")
    def host_login() -> None:  # pyright: ignore[reportUnusedFunction]  # Why: registered through the FastAPI decorator.
        raise HTTPException(
            status_code=401,
            detail="session required",
            headers={"HX-Redirect": "/admin/login"},
        )

    response = TestClient(app, follow_redirects=False).get(
        "/admin/login", headers={"HX-Request": "true"}
    )

    assert response.status_code == 401
    assert "hx-redirect" not in response.headers, (
        "htmx follows HX-Redirect on a 401 too; leaving the self-target in place "
        "would restart the refusal instead of showing the honest page"
    )
    assert_branded_minimal_chrome(response.text, base_path="/admin")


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
    assert_branded_minimal_chrome(response.text)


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
    mutating request keeps its page and links to the login route with a safe
    GET-able mount landing target instead of the POST-only mutation path."""
    authenticated = False

    async def toggleable_auth(_request: Request) -> str:
        if not authenticated:
            raise HTTPException(status_code=401, detail="invalid admin token")
        return "operator@example.com"

    client = _client_authenticated_by(
        toggleable_auth,
        monkeypatch,
        login_url="/login",
        home_url="/home",
    )
    response = client.post("/queues/default/pause", headers={"Accept": "text/html"})

    assert response.status_code == 401
    assert "location" not in response.headers
    assert response.headers["cache-control"] == "no-store"
    assert "Sign in required" in response.text
    assert 'href="/login?next=%2F"' in response.text
    assert 'href="/home"' in response.text, "the host home page is the second way out"
    assert "Return to home" in response.text
    assert_branded_minimal_chrome(response.text)

    match = re.search(r'href="(/login\?[^"]+)"', response.text)
    assert match is not None
    next_target = parse_qs(urlsplit(match.group(1)).query)["next"][0]
    authenticated = True
    landed = client.get(next_target, follow_redirects=True)
    assert landed.status_code == 200
    assert landed.url.path == "/"


def test_a_prefixed_mount_pre_auth_401_mutation_targets_the_mount_landing_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A refused mutation on a prefixed mount carries ``<base_path>/`` as its
    return target on both browser HTML pages and htmx ``HX-Redirect`` headers,
    so signing in lands on the Fleet console at ``/admin/`` rather than a
    POST-only ``405``."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    authenticated = False

    async def toggleable_auth(_request: Request) -> str:
        if not authenticated:
            raise HTTPException(status_code=401, detail="invalid admin token")
        return "operator@example.com"

    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        _StubPool(),
        auth_dependency=toggleable_auth,
        base_path="/admin",
        login_url="/login",
        home_url="/home",
    )
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    client = TestClient(app, follow_redirects=False)

    mutation_path = "/admin/jobs/0198e2a7-9c1b-7c6a-b2f5-3f4a5b6c7d8e/cancel"
    html_refusal = client.post(mutation_path, headers={"Accept": "text/html"})
    assert html_refusal.status_code == 401
    assert 'href="/login?next=%2Fadmin%2F"' in html_refusal.text
    assert_branded_minimal_chrome(html_refusal.text, base_path="/admin")

    htmx_refusal = client.post(mutation_path, headers={"HX-Request": "true"})
    assert htmx_refusal.status_code == 401
    assert htmx_refusal.headers["hx-redirect"] == "/login?next=%2Fadmin%2F"
    assert htmx_refusal.headers["cache-control"] == "no-store"

    match = re.search(r'href="(/login\?[^"]+)"', html_refusal.text)
    assert match is not None
    next_target = parse_qs(urlsplit(match.group(1)).query)["next"][0]
    authenticated = True
    landed = client.get(next_target, follow_redirects=True)
    assert landed.status_code == 200
    assert landed.url.path == "/admin/"


@pytest.mark.parametrize(
    "topology",
    ADMIN_MOUNT_TOPOLOGIES,
    ids=ADMIN_MOUNT_TOPOLOGY_IDS,
)
def test_a_refused_mutation_lands_on_the_browser_visible_mount_root(
    topology: MountedAdminTopology,
) -> None:
    """A refused POST is never replayed through the login route, so the page's
    ``Sign in`` link carries the mount's own landing page as its return path -
    the browser-visible URL, whatever shape the host mounted the router in.
    """
    client = mounted_admin_client(
        _StubPool(),
        topology,
        auth_dependency=_unauthorized_with_a_live_session,
        login_url="/login",
    )

    response = client.post(
        f"{topology.request_prefix}/jobs/{new_uuid()}/cancel", headers={"Accept": "text/html"}
    )

    assert response.status_code == 401
    assert response.headers["cache-control"] == "no-store"
    match = re.search(r'href="(/login\?[^"]+)"', response.text)
    assert match is not None, "a refused mutation keeps the page and its sign-in link"
    assert parse_qs(urlsplit(match.group(1)).query) == {"next": [topology.landing]}


@pytest.mark.parametrize(
    "topology",
    ADMIN_MOUNT_TOPOLOGIES,
    ids=ADMIN_MOUNT_TOPOLOGY_IDS,
)
@pytest.mark.parametrize("method", ["GET", "HEAD"])
def test_a_refused_navigation_returns_to_the_page_the_caller_asked_for(
    topology: MountedAdminTopology, method: str
) -> None:
    """A refused GET/HEAD returns to the browser-visible page and query the
    caller asked for in every mounting topology, including behind a
    prefix-stripping proxy whose external prefix lives only in ``base_path``."""
    client = mounted_admin_client(
        _StubPool(),
        topology,
        auth_dependency=_unauthorized_with_a_live_session,
        login_url="/login",
    )

    response = client.request(
        method,
        f"{topology.request_prefix}/queues?status=failed",
        headers={"Accept": "text/html"},
    )

    assert response.status_code == 302
    assert _location_query(response) == {"next": [f"{topology.landing}queues?status=failed"]}


@pytest.mark.parametrize(
    "topology",
    ADMIN_MOUNT_TOPOLOGIES,
    ids=ADMIN_MOUNT_TOPOLOGY_IDS,
)
def test_a_pre_auth_403_renders_the_admin_page_in_every_topology(
    topology: MountedAdminTopology,
) -> None:
    """A caller refused before authentication completes gets the admin's own
    branded 403 with the host home page as its way out, in every mounting
    shape - never a host 500, a JSON wall, or the login route."""
    client = mounted_admin_client(
        _StubPool(),
        topology,
        auth_dependency=_forbidden_with_a_live_session,
        login_url="/login",
        home_url="/home",
    )

    response = client.get(f"{topology.request_prefix}/queues", headers={"Accept": "text/html"})

    assert response.status_code == 403
    assert response.headers["content-type"].startswith("text/html")
    assert "Access denied" in response.text
    assert "Return to home" in response.text
    assert 'href="/home"' in response.text
    assert "Sign in required" not in response.text
    assert_branded_minimal_chrome(response.text, base_path=topology.base_path)


@pytest.mark.parametrize(
    ("base_path", "root_path", "landing"),
    [
        pytest.param("/admin", "", "/admin/", id="root-mount"),
        pytest.param("/taskq/admin", "/taskq", "/taskq/admin/", id="root-in-base-path"),
        pytest.param("/edge/admin", "/edge", "/edge/admin/", id="stripped-proxy-root"),
    ],
)
def test_a_refused_mutation_without_a_request_app_uses_the_configured_prefix(
    base_path: str, root_path: str, landing: str
) -> None:
    """A synthetic ``Request`` carries no app to ask where the router sits, so
    the landing page falls back to ``base_path`` with the ASGI root stripped:
    behind a non-stripping proxy the configured path already carries it."""
    redirects = AuthRedirects.validated(
        login_url="/login", login_next_param="next", home_url=None, base_path=base_path
    )
    request = Request(
        {
            "type": "http",
            "method": "POST",
            "path": "/queues",
            "root_path": root_path,
            "headers": [],
            "query_string": b"",
        }
    )

    target = redirects.sign_in_target(request)

    assert target is not None
    assert parse_qs(urlsplit(target).query) == {"next": [landing]}


def test_mount_prefix_resolution_defaults_to_the_segment_stripping_fallback() -> None:
    """Direct callers with a synthetic request need no route-name argument."""
    request = Request(
        {
            "type": "http",
            "method": "GET",
            "path": "/admin/queues",
            "root_path": "/taskq",
            "headers": [],
            "query_string": b"",
        }
    )

    assert resolve_app_mount_prefix(request, base_path="/taskq/admin") == "/admin"


def test_a_refused_mutation_falls_back_when_the_index_route_is_not_registered_there() -> None:
    """An app that does not carry this bundle's index route cannot report the
    mount, so the configured prefix is the fallback rather than a crash."""
    redirects = AuthRedirects.validated(
        login_url="/login",
        login_next_param="next",
        home_url=None,
        base_path="/edge/admin",
        index_route_name="taskq_admin_index_unregistered",
    )
    request = Request(
        {
            "type": "http",
            "method": "POST",
            "path": "/queues",
            "root_path": "",
            "headers": [],
            "query_string": b"",
            "app": FastAPI(),
        }
    )

    target = redirects.sign_in_target(request)

    assert target is not None
    assert parse_qs(urlsplit(target).query) == {"next": ["/edge/admin/"]}


class _DuckAppWithoutRoutes:
    def __init__(self, paths: dict[str, str]) -> None:
        self._paths = paths
        self.asked: list[str] = []

    def url_path_for(self, name: str, /, **path_params: object) -> str:
        self.asked.append(name)
        path = self._paths.get(name)
        if path is None:
            raise NoMatchFound(name, path_params)
        return path


def test_mount_prefix_resolution_falls_back_to_a_duck_app_url_path_for() -> None:
    """An app exposing only ``url_path_for`` resolves the mount through it,
    and a miss there uses the root-path stripping fallback."""
    app = _DuckAppWithoutRoutes({"taskq_admin_index": "/mounted/"})
    request = Request(
        {
            "type": "http",
            "method": "GET",
            "path": "/queues",
            "root_path": "",
            "headers": [],
            "query_string": b"",
            "app": app,
        }
    )

    assert (
        resolve_app_mount_prefix(request, base_path="/admin", index_route_name="taskq_admin_index")
        == "/mounted"
    )
    assert app.asked == ["taskq_admin_index"]

    missing = _DuckAppWithoutRoutes({})
    missing_request = Request(
        {
            "type": "http",
            "method": "GET",
            "path": "/admin/queues",
            "root_path": "/edge",
            "headers": [],
            "query_string": b"",
            "app": missing,
        }
    )

    assert (
        resolve_app_mount_prefix(
            missing_request, base_path="/edge/admin", index_route_name="taskq_admin_index"
        )
        == "/admin"
    )
    assert missing.asked == ["taskq_admin_index"]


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
    assert_branded_minimal_chrome(response.text)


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


def test_built_in_sso_browser_redirect_takes_precedence_while_htmx_honors_login_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Built-in SSO keeps its own ``302`` to ``login_path`` on browser HTML
    navigations, while ``HX-Request: true`` polls receive ``401`` and honor the
    mount's ``login_url`` via ``HX-Redirect``."""
    pytest.importorskip("itsdangerous")
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    session_manager = _sso_session.SessionManager(
        secret="sso-precedence-test-secret-32bytes", secure_cookie=False
    )
    sso_auth = _sso_session.create_auth_dependency(
        session_manager,
        allowed_groups=frozenset({"ops"}),
        login_path="/admin/login",
    )
    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        _StubPool(),
        auth_dependency=sso_auth,
        base_path="/admin",
        login_url="/host-login",
        home_url="/home",
    )
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    client = TestClient(app, follow_redirects=False)

    browser = client.get("/admin/queues", headers={"Accept": "text/html"})
    assert browser.status_code == 302
    assert browser.headers["location"] == "/admin/login"
    assert browser.headers["cache-control"] == "no-store"
    assert browser.content == b""

    htmx_poll = client.get(
        "/admin/queues",
        headers={"Accept": "text/html", "HX-Request": "true"},
    )
    assert htmx_poll.status_code == 401
    assert htmx_poll.headers["hx-redirect"] == "/host-login?next=%2Fadmin%2Fqueues"
    assert htmx_poll.headers["cache-control"] == "no-store"
    assert "location" not in htmx_poll.headers


def test_a_custom_dependency_raising_302_on_htmx_passes_through_untouched(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Any dependency raising its own ``3xx`` passes through unrendered with
    its own ``Location`` and no ``HX-Redirect``, even on htmx requests."""
    response = _client_authenticated_by(
        _handed_to_login,
        monkeypatch,
        login_url="/host-login",
    ).get("/queues", headers={"HX-Request": "true"})

    assert response.status_code == 302
    assert response.headers["location"] == "/login?next=%2Fadmin%2Fqueues"
    assert "hx-redirect" not in response.headers
    assert response.content == b""


def test_minimal_chrome_helper_rejects_a_prefixed_brand_link() -> None:
    """The shared minimal-chrome assertion must catch a prefixed mount's brand
    link (``href="/admin/"``), not only the root mount's ``href="/"``."""
    leaked_brand_html = (
        '<link href="/admin/static/admin.css">'
        '<script src="/admin/static/chrome.js"></script>'
        "<button data-theme-toggle></button>"
        '<a href="/admin/">TaskQ Admin</a>'
    )
    with pytest.raises(AssertionError, match="brand must not link back"):
        assert_branded_minimal_chrome(leaked_brand_html, base_path="/admin")
