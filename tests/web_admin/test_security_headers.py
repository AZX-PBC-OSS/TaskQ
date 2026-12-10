"""Security response contracts on the admin UI: framing, CSRF-cookie
``Secure``, and strict host Content-Security-Policy compatibility.

The framing and cookie gaps matter specifically behind a TLS-terminating
edge (Azure Application Gateway / App Service): the app sees plain ``http``
internally, so anything derived from ``request.url.scheme`` is wrong there.

Every assertion here is on an observable response - a header, or the markup
an ``HTMLParser`` reads off a real HTTP response - never on source text.
"""

import json
from collections.abc import Callable
from html.parser import HTMLParser

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

import structlog.types
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from httpx import Response
from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from taskq.web.admin import AdminBundle

from . import StubPool
from ._fixtures import STRICT_CSP_ROUTE_URLS


def _set_cookie(client: TestClient, path: str, name: str) -> str:
    """Return the raw ``Set-Cookie`` line for *name* from a GET of *path*."""
    response = client.get(path)
    assert response.status_code == 200, response.status_code
    for line in response.headers.get_list("set-cookie"):
        if line.startswith(f"{name}="):
            return line
    raise AssertionError(f"no Set-Cookie for {name!r}: {response.headers.get_list('set-cookie')}")


# ── Gap 1: clickjacking / UI redress ──────────────────────────────────────


def test_html_response_forbids_being_framed(make_app: Callable[..., TestClient]) -> None:
    """An admin page must not be loadable inside a third-party frame.

    CSRF is no defence: the framed page is the real, same-origin, already-
    authenticated page, so a click an attacker's page tricks the user into carries
    both the session cookie and a valid CSRF token.
    """
    client = make_app()
    response = client.get("/queues")

    assert response.status_code == 200
    assert response.headers["x-frame-options"] == "DENY"
    assert response.headers.get_list("content-security-policy") == ["frame-ancestors 'none'"]


def test_framing_defence_is_configurable_to_same_origin(
    make_app: Callable[..., TestClient],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A host app embedding the admin UI in its own dashboard can opt into
    same-origin framing; the default stays the closed one."""
    monkeypatch.setenv("TASKQ_ADMIN_UI_FRAME_ANCESTORS", "self")
    client = make_app()
    response = client.get("/queues")

    assert response.headers["x-frame-options"] == "SAMEORIGIN"
    assert "frame-ancestors 'self'" in response.headers["content-security-policy"]


def test_invalid_frame_ancestors_value_is_rejected(
    make_app: Callable[..., TestClient],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A typo must fail loudly rather than silently emitting a header that
    permits framing."""
    from dotenvmodel import ConstraintViolationError

    monkeypatch.setenv("TASKQ_ADMIN_UI_FRAME_ANCESTORS", "everyone")
    with pytest.raises(ConstraintViolationError, match=r"admin_ui_frame_ancestors"):
        make_app()


def test_host_content_security_policy_survives_alongside_frame_ancestors(
    stub_pool: StubPool,
) -> None:
    """A host page mounted on the admin router that carries its own
    ``Content-Security-Policy`` keeps it: TaskQ appends its
    ``frame-ancestors`` policy as a second header rather than overwriting,
    so under CSP3 a browser enforces both — the host's ``script-src``/
    ``style-src`` and TaskQ's framing refusal — without weakening either.
    """
    from fastapi import FastAPI
    from fastapi.responses import Response

    from taskq.web.admin import create_router, setup_admin_state

    host_csp = "script-src 'self'; style-src 'self'"
    bundle = create_router(stub_pool)

    @bundle.router.get("/host-dashboard")
    def host_dashboard() -> Response:
        # The documented host extension point (custom routes on
        # bundle.router are served through the admin's CSRF route class).
        return Response(
            content="<html>host dashboard</html>",
            media_type="text/html",
            headers={"Content-Security-Policy": host_csp},
        )

    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    client = TestClient(app)

    response = client.get("/host-dashboard")

    assert response.status_code == 200
    assert response.headers.get_list("content-security-policy") == [
        host_csp,
        "frame-ancestors 'none'",
    ]
    assert response.headers["x-frame-options"] == "DENY"


# ── Gap 2: CSRF cookie Secure behind TLS termination ──────────────────────


def test_secure_cookies_defaults_to_on(monkeypatch: pytest.MonkeyPatch) -> None:
    """The suite-wide fixture turns this off for http TestClient traffic, so
    pin the shipped default here."""
    from taskq.settings import TaskQSettings

    monkeypatch.delenv("TASKQ_ADMIN_UI_SECURE_COOKIES", raising=False)
    assert TaskQSettings.load().admin_ui_secure_cookies is True


def test_csrf_cookie_is_secure_over_plain_http_behind_a_tls_terminator(
    make_app: Callable[..., TestClient],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TestClient speaks http://testserver - exactly what the app sees behind
    Azure Application Gateway. Deriving ``secure`` from the observed scheme
    silently drops the flag there; the configured value must not."""
    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "true")
    client = make_app()
    line = _set_cookie(client, "/queues", "taskq_csrf_token")
    assert "Secure" in line, line


def test_csrf_cookie_secure_can_be_disabled_for_local_http_dev(
    make_app: Callable[..., TestClient],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")
    client = make_app()
    line = _set_cookie(client, "/queues", "taskq_csrf_token")
    assert "Secure" not in line, line


def test_insecure_cookie_over_https_warns(
    make_app: Callable[..., TestClient],
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Serving real HTTPS with secure cookies switched off is a misconfiguration
    that costs the session on the next plaintext hop - say so loudly."""
    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")
    client = make_app()
    client.get("https://testserver/queues")

    events = [e for e in structlog_capture if e.get("event") == "admin-ui-cookie-scheme-mismatch"]
    assert events, [e.get("event") for e in structlog_capture]
    assert events[0]["log_level"] == "warning"


def test_scheme_mismatch_warning_fires_once_not_per_request(
    make_app: Callable[..., TestClient],
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")
    client = make_app()
    for _ in range(3):
        client.get("https://testserver/queues")

    events = [e for e in structlog_capture if e.get("event") == "admin-ui-cookie-scheme-mismatch"]
    assert len(events) == 1, events


def test_matching_scheme_and_configuration_does_not_warn(
    make_app: Callable[..., TestClient],
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "true")
    client = make_app()
    client.get("https://testserver/queues")

    events = [e for e in structlog_capture if e.get("event") == "admin-ui-cookie-scheme-mismatch"]
    assert not events, events


# ── Strict host Content-Security-Policy (script-src 'self') ───────────────
#
# A host mounts the admin router under its own policy. The strict one is
# `script-src 'self'`: no inline script, no `eval`, no `new Function`. TaskQ
# emits no script-src of its own, so the host's middleware supplies it, and
# TaskQ's `frame-ancestors` must survive alongside it. These tests drive the
# assembled app over HTTP and read the parsed response: a template that starts
# shipping inline code again fails here even though every server-side render
# assertion still passes.

_HOST_SCRIPT_SRC = "script-src 'self'"
_FRAME_ANCESTORS = "frame-ancestors 'none'"
_DATA_ISLAND_TYPE = "application/json"
_URL_BEARING_ATTRIBUTES = frozenset({"href", "src", "action", "formaction", "xlink:href"})


class _AppendHostCsp:
    """A host application's strict-CSP middleware over the mounted admin app.

    Pure ASGI, and an append: Starlette runs middleware outside the route, so
    assigning the header here would drop the ``frame-ancestors`` policy the
    admin router set - the host middleware pattern
    ``docs/guides/admin-ui.md`` documents.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        async def send_with_host_policy(message: Message) -> None:
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message).append("Content-Security-Policy", _HOST_SCRIPT_SRC)
            await send(message)

        await self.app(scope, receive, send_with_host_policy)


class _CspResponseAudit(HTMLParser):
    """What a strict ``script-src 'self'`` policy judges in one parsed page.

    Collects each ``<script>`` element's loading shape (external ``src`` vs
    the ``type`` of an inline element), every ``on*=`` attribute, and every
    ``javascript:`` URL. Script bodies are captured verbatim: the browser does
    not decode character references inside a script element, and neither does
    this parser.
    """

    def __init__(self) -> None:
        super().__init__()
        self.scripts: list[dict[str, str | None]] = []
        self.inline_handlers: list[tuple[str, str]] = []
        self.javascript_urls: list[tuple[str, str, str]] = []
        self._open_script: dict[str, str | None] | None = None
        self._body: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attributes = dict(attrs)
        for name, value in attrs:
            if name.startswith("on") and len(name) > 2:
                self.inline_handlers.append((tag, name))
            if (
                name in _URL_BEARING_ATTRIBUTES
                and value is not None
                and value.strip().lower().startswith("javascript:")
            ):
                self.javascript_urls.append((tag, name, value))
        if tag == "script":
            self._open_script = {
                "src": attributes.get("src"),
                "type": (attributes.get("type") or "").strip().lower(),
            }
            self._body = []

    def handle_data(self, data: str) -> None:
        if self._open_script is not None:
            self._body.append(data)

    def _finish_script(self) -> None:
        if self._open_script is None:
            return
        self.scripts.append({**self._open_script, "body": "".join(self._body)})
        self._open_script = None
        self._body = []

    def handle_endtag(self, tag: str) -> None:
        if tag == "script":
            self._finish_script()

    def close(self) -> None:
        super().close()
        # Browsers execute an unclosed script at EOF; audit it too.
        self._finish_script()


def _script_violations(
    client: TestClient, path: str, audit: _CspResponseAudit, assets: dict[str, Response]
) -> list[str]:
    """Every way one page's scripts can break a ``script-src 'self'`` policy."""
    problems: list[str] = []
    external = 0
    islands = 0
    for script in audit.scripts:
        src = script["src"]
        if src is None:
            if script["type"] != _DATA_ISLAND_TYPE:
                problems.append(
                    f"{path}: inline executable <script type={script['type'] or 'text/javascript'}>, "
                    "which a strict host policy blocks"
                )
                continue
            try:
                json.loads(script["body"] or "")
            except ValueError as exc:
                problems.append(f"{path}: the {_DATA_ISLAND_TYPE} island does not parse: {exc}")
            islands += 1
            continue
        external += 1
        if (script["body"] or "").strip():
            problems.append(f"{path}: <script src={src!r}> also carries an inline body")
        if not src.startswith("/static/"):
            problems.append(f"{path}: {src!r} is not a same-origin /static asset")
            continue
        if src not in assets:
            assets[src] = client.get(src)
        asset = assets[src]
        if asset.status_code != 200:
            problems.append(f"{path}: {src} answered {asset.status_code}, not 200")
        elif not asset.text:
            problems.append(f"{path}: {src} served an empty body")
    # Non-vacuity: every admin page extends the base layout, so a page that
    # renders no external script (or no island) is a page this audit never
    # really looked at.
    if external == 0:
        problems.append(f"{path}: rendered no external script for the audit to judge")
    if islands == 0:
        problems.append(f"{path}: rendered no JSON island for the audit to parse")
    return problems


def _response_violations(
    client: TestClient, path: str, response: Response, assets: dict[str, Response]
) -> list[str]:
    problems: list[str] = []
    policies = response.headers.get_list("content-security-policy")
    if policies.count(_HOST_SCRIPT_SRC) != 1:
        problems.append(
            f"{path}: the host {_HOST_SCRIPT_SRC!r} policy is missing or duplicated: {policies}"
        )
    if _FRAME_ANCESTORS not in policies:
        problems.append(
            f"{path}: TaskQ's {_FRAME_ANCESTORS!r} policy was replaced by the host's: {policies}"
        )
    audit = _CspResponseAudit()
    audit.feed(response.text)
    audit.close()
    problems += [
        f"{path}: inline event handler {name}= on <{tag}>" for tag, name in audit.inline_handlers
    ]
    problems += [
        f"{path}: javascript: URL in {name}= on <{tag}> ({value!r})"
        for tag, name, value in audit.javascript_urls
    ]
    problems += _script_violations(client, path, audit, assets)
    return problems


def test_every_admin_page_satisfies_a_strict_host_csp(strict_csp_admin_app: FastAPI) -> None:
    """Every Admin HTML route, served under ``Content-Security-Policy:
    script-src 'self'``, ships zero inline executable script, zero inline
    event handler, zero ``javascript:`` URL, only same-origin ``/static``
    scripts that serve 200, and JSON islands that parse. Both the host's
    policy and TaskQ's framing policy ride every response."""
    client = TestClient(_AppendHostCsp(strict_csp_admin_app))
    # One fetch per distinct asset: every page references the same handful.
    assets: dict[str, Response] = {}
    violations: list[str] = []
    for path in STRICT_CSP_ROUTE_URLS.values():
        response = client.get(path)
        if response.status_code != 200:
            violations.append(f"{path}: answered {response.status_code}, not 200")
            continue
        violations += _response_violations(client, path, response, assets)
    assert violations == [], "\n".join(violations)


def test_the_response_audit_checks_a_script_closed_by_end_of_document(
    strict_csp_admin_app: FastAPI,
) -> None:
    """HTML ends a script at EOF too; an unclosed tag must not evade the audit."""
    response = Response(
        200,
        headers=[
            ("content-security-policy", _HOST_SCRIPT_SRC),
            ("content-security-policy", _FRAME_ANCESTORS),
        ],
        text=(
            '<script src="/static/chrome.js"></script>'
            '<script type="application/json">{}</script>'
            "<script>alert(1)"
        ),
    )

    violations = _response_violations(TestClient(strict_csp_admin_app), "/broken", response, {})

    assert violations == [
        "/broken: inline executable <script type=text/javascript>, "
        "which a strict host policy blocks"
    ]


def test_the_html_error_page_satisfies_a_strict_host_csp(strict_csp_admin_app: FastAPI) -> None:
    """A 404 an operator actually hits - an unknown dead-letter id - renders
    the branded HTML error page, and that page is subject to the same policy
    as every list and detail page."""
    client = TestClient(_AppendHostCsp(strict_csp_admin_app))
    path = "/dead-letters/00000000-0000-0000-0000-0000000000ff"
    # A browser navigation: the admin answers an operator's 404 with the
    # branded HTML page only for an HTML-wanting request.
    response = client.get(path, headers={"accept": "text/html"})
    assert response.status_code == 404, response.text[:400]
    assert "text/html" in response.headers["content-type"]
    violations = _response_violations(client, path, response, {})
    assert violations == [], "\n".join(violations)


def test_the_mounted_root_redirects_into_an_audited_page(strict_csp_admin_app: FastAPI) -> None:
    """``/`` is a redirect rather than a page, so the sweep cannot audit it
    directly; pin that it lands on a page the sweep does audit."""
    client = TestClient(_AppendHostCsp(strict_csp_admin_app))
    response = client.get("/", follow_redirects=False)
    assert response.status_code == 302, response.status_code
    policies = response.headers.get_list("content-security-policy")
    assert policies.count(_HOST_SCRIPT_SRC) == 1, policies
    assert _FRAME_ANCESTORS in policies, policies
    # Relative on purpose: the target resolves below whatever prefix the
    # admin is mounted under, and never escapes it.
    assert response.headers["location"] == "queues"
    assert client.get("/", follow_redirects=True).url.path == "/queues"


def _serves_html(route: APIRoute) -> bool:
    response_class: object = route.response_class
    return isinstance(response_class, type) and issubclass(response_class, HTMLResponse)


def test_the_contract_covers_every_admin_html_route(strict_csp_admin_bundle: AdminBundle) -> None:
    """The audit's page list is checked against the router's own HTML route
    table: a new page fails here until its template is audited, rather than
    silently escaping a hand-kept list."""
    html_routes = {
        route.path
        for route in strict_csp_admin_bundle.router.routes
        if isinstance(route, APIRoute) and _serves_html(route) and "GET" in (route.methods or ())
    }
    assert html_routes == set(STRICT_CSP_ROUTE_URLS), (
        f"uncovered Admin HTML routes: {sorted(html_routes - set(STRICT_CSP_ROUTE_URLS))}; "
        f"stale entries: {sorted(set(STRICT_CSP_ROUTE_URLS) - html_routes)}"
    )


@pytest.mark.parametrize(
    "asset_path",
    [
        "/static/alpine.min.js",
        "/static/admin.js",
        "/static/chrome.js",
        "/static/realtime.js",
    ],
)
def test_static_assets_require_revalidation_and_answer_304_on_matching_etag(
    strict_csp_admin_app: FastAPI,
    asset_path: str,
) -> None:
    """Unversioned static scripts must not be cached blindly across upgrades:
    ``public, no-cache`` forces revalidation so fresh HTML never runs with a
    stale script, while ``FileResponse``'s ETag still answers ``304`` fast."""
    client = TestClient(strict_csp_admin_app)
    first = client.get(asset_path)
    assert first.status_code == 200
    assert first.headers["cache-control"] == "public, no-cache"
    etag = first.headers.get("etag")
    assert etag, f"{asset_path} must emit an ETag validator for conditional revalidation"
    assert first.headers.get("last-modified"), (
        f"{asset_path} must emit Last-Modified alongside ETag"
    )

    revalidated = client.get(asset_path, headers={"If-None-Match": etag})
    assert revalidated.status_code == 304
    assert revalidated.content == b""
    assert revalidated.headers["cache-control"] == "public, no-cache"
