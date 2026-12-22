"""Security response contracts on the admin UI: framing, the CSRF cookie
(which responses carry it, and its ``Secure`` flag), and strict host
Content-Security-Policy compatibility.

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
from ._fixtures import STRICT_CSP_ROUTE_URLS, make_admin_client_factory


@pytest.fixture(params=["legacy", "shared-blueprint"])
def make_app(request: pytest.FixtureRequest, stub_pool: StubPool) -> Callable[..., TestClient]:
    """The admin test app assembled through ``create_router`` and through one
    shared ``compile_admin_router`` blueprint bound per app."""
    return make_admin_client_factory(assembly=request.param, default_pool=stub_pool)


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


# ── Which responses carry the synchronizer token ─────────────────────────────
#
# The cookie is the CSRF token's second half, so it belongs on the response
# that renders the form holding the first half, and nowhere else. These host
# routes are the documented extension point (registered on ``bundle.router``),
# so they are served by the same route class as all the admin's dynamic routes.


def _admin_client_with_response_outcomes(stub_pool: StubPool) -> TestClient:
    """An admin app with one route per response shape the CSRF class judges."""
    from fastapi import HTTPException
    from fastapi.responses import JSONResponse, RedirectResponse
    from starlette.responses import Response as StarletteResponse

    from taskq.web.admin import create_router, setup_admin_state

    bundle = create_router(stub_pool)

    @bundle.router.get("/responses/found")
    def response_found() -> dict[str, str]:
        return {"response": "found"}

    @bundle.router.get("/responses/created", status_code=201)
    def response_created() -> dict[str, str]:
        return {"response": "created"}

    @bundle.router.get("/responses/redirect")
    def response_redirect() -> StarletteResponse:
        return RedirectResponse(url="/responses/found", status_code=307)

    @bundle.router.get("/responses/no-content")
    def response_no_content() -> StarletteResponse:
        return StarletteResponse(status_code=204)

    @bundle.router.get("/responses/refused")
    def response_refused() -> None:
        raise HTTPException(status_code=403, detail="refused")

    @bundle.router.get("/responses/outage")
    def response_outage() -> None:
        raise HTTPException(status_code=500, detail="outage")

    @bundle.router.get("/responses/uncacheable")
    def response_uncacheable() -> StarletteResponse:
        return JSONResponse(
            {"detail": "sign in"}, status_code=401, headers={"Cache-Control": "no-store"}
        )

    @bundle.router.get("/responses/public-max-age")
    def response_public_max_age() -> StarletteResponse:
        return HTMLResponse(
            "<html><body>publicly cached</body></html>",
            headers={"Cache-Control": "public, max-age=600"},
        )

    @bundle.router.get("/responses/private-max-age")
    def response_private_max_age() -> StarletteResponse:
        return HTMLResponse(
            "<html><body>privately cached</body></html>",
            headers={"Cache-Control": "private, max-age=60"},
        )

    @bundle.router.get("/responses/private-no-cache")
    def response_private_no_cache() -> StarletteResponse:
        return HTMLResponse(
            "<html><body>private revalidated</body></html>",
            headers={"Cache-Control": "private, no-cache"},
        )

    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    return TestClient(app, follow_redirects=False)


def _csrf_cookie_lines(response: Response) -> list[str]:
    """The ``taskq_csrf_token`` ``Set-Cookie`` lines *response* carries."""
    return [
        line
        for line in response.headers.get_list("set-cookie")
        if line.startswith("taskq_csrf_token=")
    ]


@pytest.mark.parametrize(
    ("path", "expected_status", "mints_cookie"),
    [
        ("/queues", 200, True),
        ("/responses/found", 200, True),
        ("/responses/created", 201, True),
        ("/responses/redirect", 307, False),
        ("/responses/no-content", 204, False),
        ("/responses/refused", 403, False),
        ("/responses/outage", 500, False),
    ],
)
def test_the_csrf_cookie_is_minted_for_2xx_gets_except_204(
    stub_pool: StubPool, path: str, expected_status: int, mints_cookie: bool
) -> None:
    """A redirect, a refusal, an outage, or an empty 204 renders no form, so
    there is no hidden field for the token to pair with; a token minted there
    would ride on a response whose own cache directive may forbid storing it.
    """
    response = _admin_client_with_response_outcomes(stub_pool).get(path)

    assert response.status_code == expected_status
    assert bool(_csrf_cookie_lines(response)) is mints_cookie, response.headers.get_list(
        "set-cookie"
    )


def test_a_dynamic_response_keeps_its_own_cache_directive(stub_pool: StubPool) -> None:
    """The admin marks its dynamic responses revalidate-only, preserving an
    explicit non-public storage-forbidding or private-revalidation policy
    (``no-store``, ``private, no-cache``) while failing closed over permissive
    ``public`` or ``max-age`` directives even when a CSRF cookie is minted."""
    client = _admin_client_with_response_outcomes(stub_pool)

    found = client.get("/responses/found")
    assert found.status_code == 200
    assert found.headers["cache-control"] == "no-cache"

    uncacheable = client.get("/responses/uncacheable")
    assert uncacheable.status_code == 401
    assert uncacheable.headers["cache-control"] == "no-store"

    private_revalidated = client.get("/responses/private-no-cache")
    assert private_revalidated.status_code == 200
    assert private_revalidated.headers["cache-control"] == "private, no-cache"
    assert _csrf_cookie_lines(private_revalidated)

    for permissive_path in ("/responses/public-max-age", "/responses/private-max-age"):
        overwritten = client.get(permissive_path)
        assert overwritten.status_code == 200
        assert _csrf_cookie_lines(overwritten), "the 200 HTML response still mints the CSRF cookie"
        assert overwritten.headers.get_list("cache-control") == ["no-cache"], (
            f"{permissive_path} must not remain cacheable with a minted CSRF cookie"
        )


@pytest.mark.parametrize(
    ("method", "path", "expected_status"),
    [("GET", "/no-such-page", 404), ("PUT", "/queues", 405)],
    ids=["router-404", "router-405"],
)
def test_router_level_html_errors_carry_framing_and_cache_policy(
    make_app: Callable[..., TestClient],
    method: str,
    path: str,
    expected_status: int,
) -> None:
    """Unmatched-route 404 and method-mismatch 405 HTML responses are rendered
    by the app-level error handler rather than a route class, so they must
    still carry the mount's framing headers and revalidation cache policy."""
    client = make_app()
    response = client.request(method, path, headers={"Accept": "text/html"})

    assert response.status_code == expected_status
    assert response.headers["content-type"].startswith("text/html")
    assert response.headers["x-frame-options"] == "DENY"
    assert response.headers.get_list("content-security-policy") == ["frame-ancestors 'none'"]
    assert response.headers["cache-control"] == "no-cache"


@pytest.mark.parametrize(
    ("method", "path", "expected_status"),
    [("GET", "/no-such-page", 404), ("PUT", "/queues", 405)],
    ids=["router-404", "router-405"],
)
def test_router_level_html_errors_honor_same_origin_framing_and_host_csp(
    stub_pool: StubPool,
    monkeypatch: pytest.MonkeyPatch,
    method: str,
    path: str,
    expected_status: int,
) -> None:
    """Router-level 404/405 responses honor ``TASKQ_ADMIN_UI_FRAME_ANCESTORS=self``
    and compose cleanly with a host's own ``Content-Security-Policy``."""
    from taskq.web.admin import create_router, setup_admin_state

    monkeypatch.setenv("TASKQ_ADMIN_UI_FRAME_ANCESTORS", "self")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    client = TestClient(_AppendHostCsp(app))

    response = client.request(method, path, headers={"Accept": "text/html"})

    assert response.status_code == expected_status
    assert response.headers["x-frame-options"] == "SAMEORIGIN"
    assert response.headers["cache-control"] == "no-cache"
    policies = response.headers.get_list("content-security-policy")
    assert "frame-ancestors 'self'" in policies
    assert _HOST_SCRIPT_SRC in policies


# ── Strict host Content-Security-Policy (script-src 'self', style-src 'self')
#
# A host mounts the admin router under its own policy. The strict one is
# `script-src 'self'; style-src 'self'`: no inline script, no `eval`, no
# `new Function`, no `<style>` element. TaskQ emits no script-src/style-src
# of its own, so the host's middleware supplies them, and TaskQ's
# `frame-ancestors` must survive alongside it. These tests drive the
# assembled app over HTTP and read the parsed response: a template that starts
# shipping inline code or an inline style block again fails here even though
# every server-side render assertion still passes.

_HOST_SCRIPT_SRC = "script-src 'self'"
_FRAME_ANCESTORS = "frame-ancestors 'none'"
_DATA_ISLAND_TYPE = "application/json"
_URL_BEARING_ATTRIBUTES = frozenset({"href", "src", "action", "formaction", "xlink:href"})


class _AppendHostCsp:
    """A host application's strict-CSP middleware over the mounted admin app.

    Pure ASGI, and an append: Starlette runs middleware outside the route, so
    assigning the header here would drop the ``frame-ancestors`` policy the
    admin router set - the host middleware pattern
    ``docs/guides/admin-ui.md`` documents. ``policy`` is the header value the
    host appends; the default is the strict script policy, and the mounted
    host journeys append the fuller style policy under the same seam.
    """

    def __init__(self, app: ASGIApp, *, policy: str = _HOST_SCRIPT_SRC) -> None:
        self.app = app
        self.policy = policy

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        async def send_with_host_policy(message: Message) -> None:
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message).append("Content-Security-Policy", self.policy)
            await send(message)

        await self.app(scope, receive, send_with_host_policy)


class _CspResponseAudit(HTMLParser):
    """What strict ``script-src``/``style-src 'self'`` policies judge in one page.

    Collects each ``<script>`` element's loading shape (external ``src`` vs
    the ``type`` of an inline element), every ``on*=`` attribute, every
    ``javascript:`` URL, every ``<style>`` element, and the ``htmx-config``
    meta (HTMX injects an inline style block for its indicators unless the
    page disables it). Script bodies are captured verbatim: the browser does
    not decode character references inside a script element, and neither does
    this parser.
    """

    def __init__(self) -> None:
        super().__init__()
        self.scripts: list[dict[str, str | None]] = []
        self.inline_handlers: list[tuple[str, str]] = []
        self.javascript_urls: list[tuple[str, str, str]] = []
        self.style_elements = 0
        self.htmx_config_raw: str | None = None
        self.htmx_config: dict[str, object] | None = None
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
        if tag == "style":
            self.style_elements += 1
        elif tag == "meta" and attributes.get("name") == "htmx-config":
            self.htmx_config_raw = attributes.get("content")
            try:
                self.htmx_config = json.loads(self.htmx_config_raw or "")
            except ValueError:
                # Recorded as a violation by the response check, not swallowed.
                self.htmx_config = None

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
    client: TestClient,
    path: str,
    audit: _CspResponseAudit,
    assets: dict[str, Response],
    *,
    static_prefix: str = "/static/",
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
        if not src.startswith(static_prefix):
            problems.append(
                f"{path}: {src!r} is not a same-origin {static_prefix.rstrip('/')} asset"
            )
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
    client: TestClient,
    path: str,
    response: Response,
    assets: dict[str, Response],
    *,
    static_prefix: str = "/static/",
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
    problems += _script_violations(client, path, audit, assets, static_prefix=static_prefix)
    if audit.style_elements:
        problems.append(
            f"{path}: {audit.style_elements} inline <style> element(s), "
            "which a strict host style-src 'self' policy blocks"
        )
    if audit.htmx_config_raw is None:
        problems.append(
            f'{path}: no <meta name="htmx-config"> disabling HTMX\'s indicator style injection'
        )
    elif audit.htmx_config is None:
        problems.append(
            f"{path}: the htmx-config meta does not parse as JSON: {audit.htmx_config_raw!r}"
        )
    elif audit.htmx_config.get("includeIndicatorStyles") is not False:
        problems.append(
            f"{path}: the htmx-config meta leaves includeIndicatorStyles enabled: "
            f"{audit.htmx_config_raw!r}"
        )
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
            '<meta name="htmx-config" content=\'{"includeIndicatorStyles": false}\'>'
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


@pytest.mark.parametrize(
    ("markup", "expected_problem"),
    [
        (
            "<style>.x{color:red}</style>"
            '<meta name="htmx-config" content=\'{"includeIndicatorStyles": false}\'>',
            "inline <style> element",
        ),
        (
            '<meta name="htmx-config" content=\'{"includeIndicatorStyles": true}\'>',
            "leaves includeIndicatorStyles enabled",
        ),
        (
            '<meta name="other-config" content="{}">',
            'no <meta name="htmx-config">',
        ),
        (
            '<meta name="htmx-config" content="not-json">',
            "does not parse as JSON",
        ),
    ],
    ids=[
        "inline-style-element",
        "indicator-styles-enabled",
        "htmx-config-meta-missing",
        "htmx-config-not-json",
    ],
)
def test_the_response_audit_flags_inline_style_and_htmx_config_gaps(
    strict_csp_admin_app: FastAPI,
    markup: str,
    expected_problem: str,
) -> None:
    """The style half of the audit is load-bearing, not decorative: an inline
    ``<style>`` element, an absent, unparseable, or insufficient
    ``htmx-config`` meta each fail a rendered response."""
    response = Response(
        200,
        headers=[
            ("content-security-policy", _HOST_SCRIPT_SRC),
            ("content-security-policy", _FRAME_ANCESTORS),
        ],
        text=markup,
    )

    violations = _response_violations(TestClient(strict_csp_admin_app), "/broken", response, {})

    assert any(expected_problem in violation for violation in violations), violations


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


def test_the_mounted_root_is_the_audited_fleet_console(strict_csp_admin_app: FastAPI) -> None:
    """The mount root is the Fleet console page itself, not a redirect, and it
    carries the admin's framing policy like every other served page."""
    client = TestClient(_AppendHostCsp(strict_csp_admin_app))
    response = client.get("/")
    assert response.status_code == 200, response.text[:400]
    assert "text/html" in response.headers["content-type"]
    assert "Fleet overview" in response.text
    policies = response.headers.get_list("content-security-policy")
    assert policies.count(_HOST_SCRIPT_SRC) == 1, policies
    assert _FRAME_ANCESTORS in policies, policies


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


@pytest.mark.parametrize("asset_path", ["/static/admin.css", "/static/chrome.js"])
def test_a_static_asset_is_framed_and_carries_no_csrf_cookie(
    make_app: Callable[..., TestClient], asset_path: str
) -> None:
    """A static asset keeps the framing refusal on every outcome - a ``304``
    and a ``HEAD`` included - and never mints the synchronizer token: a
    cookie on a ``Cache-Control: public`` response is a token a shared cache
    may store and replay to another caller."""
    client = make_app()

    served = client.get(asset_path)
    assert served.status_code == 200
    assert served.headers["x-frame-options"] == "DENY"
    assert served.headers.get_list("content-security-policy") == ["frame-ancestors 'none'"]
    assert served.headers.get_list("set-cookie") == []

    revalidated = client.get(asset_path, headers={"If-None-Match": served.headers["etag"]})
    assert revalidated.status_code == 304
    assert revalidated.headers["x-frame-options"] == "DENY"
    assert revalidated.headers.get_list("content-security-policy") == ["frame-ancestors 'none'"]
    assert revalidated.headers.get_list("set-cookie") == []

    head = client.head(asset_path)
    assert head.status_code == 200
    assert head.headers["x-frame-options"] == "DENY"
    assert head.headers.get_list("set-cookie") == []


@pytest.mark.parametrize(
    "asset_path",
    [
        "/static/no-such-asset.css",
        "/static/%2e%2e/admin/__init__.py",
        "/static/bad%00name.css",
    ],
    ids=["absent", "traversal", "malformed"],
)
def test_a_refused_static_asset_is_still_a_framed_admin_response(
    make_app: Callable[..., TestClient], asset_path: str
) -> None:
    """A missing, escaping, or malformed asset answers the same browser that
    loaded it from the admin's error page, so it carries the mount's framing
    refusal and the same revalidation policy as a served asset."""
    response = make_app().get(asset_path)

    assert response.status_code == 404
    assert response.headers["cache-control"] == "public, no-cache"
    assert response.headers["x-frame-options"] == "DENY"
    assert response.headers.get_list("content-security-policy") == ["frame-ancestors 'none'"]
    assert response.headers.get_list("set-cookie") == []


def test_a_refused_static_asset_is_framed_with_legacy_manual_wiring(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Manual wiring predates the error-handler installation, but a static
    refusal must carry the same framing policy as one rendered through it."""
    from ._fixtures import legacy_wired_admin_app

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    app, _bundle = legacy_wired_admin_app(StubPool(), "taskq")

    response = TestClient(app).get("/static/no-such-asset.css")

    assert response.status_code == 404
    assert response.headers["cache-control"] == "public, no-cache"
    assert response.headers["x-frame-options"] == "DENY"
    assert response.headers.get_list("content-security-policy") == ["frame-ancestors 'none'"]
    assert response.headers.get_list("set-cookie") == []


def test_a_host_exception_keeps_its_csp_and_one_framing_policy_with_legacy_wiring(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The exception fallback composes with the host's policy and replaces,
    rather than duplicates, any caller-supplied framing header spelling."""
    from fastapi import HTTPException

    from ._fixtures import legacy_wired_admin_app

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    app, bundle = legacy_wired_admin_app(StubPool(), "taskq")

    @bundle.router.get("/host-refusal")
    def host_refusal() -> None:  # pyright: ignore[reportUnusedFunction]  # Why: registered through the FastAPI decorator.
        raise HTTPException(
            status_code=403,
            detail="refused",
            headers={
                "Content-Security-Policy": "script-src 'self'",
                "x-frame-options": "SAMEORIGIN",
                "Cache-Control": "no-store",
            },
        )

    response = TestClient(app).get("/host-refusal")

    assert response.status_code == 403
    assert response.headers["cache-control"] == "no-store"
    assert response.headers.get_list("x-frame-options") == ["DENY"]
    policies = response.headers.get_list("content-security-policy")
    assert any("script-src 'self'" in policy for policy in policies)
    assert any("frame-ancestors 'none'" in policy for policy in policies)


def test_static_assets_use_the_configured_same_origin_framing_policy(
    make_app: Callable[..., TestClient], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The static route's own class binds the mount's framing configuration."""
    monkeypatch.setenv("TASKQ_ADMIN_UI_FRAME_ANCESTORS", "self")
    client = make_app()

    served = client.get("/static/admin.css")
    assert served.status_code == 200
    revalidated = client.get("/static/admin.css", headers={"If-None-Match": served.headers["etag"]})
    missing = client.get("/static/no-such-asset.css")

    assert (revalidated.status_code, missing.status_code) == (304, 404)
    for response in (served, revalidated, missing):
        assert response.headers["x-frame-options"] == "SAMEORIGIN"
        assert response.headers.get_list("content-security-policy") == ["frame-ancestors 'self'"]


# ── State-backed policy resolution and per-app latches ─────────────────


def test_routes_without_taskq_settings_fail_closed_to_default_security_policy() -> None:
    """With no TaskQ settings on app.state, static and dynamic routes refuse
    framing and mint Secure cookies by default, ignoring a foreign host
    app.state.settings object."""
    from fastapi import APIRouter, HTTPException
    from fastapi.responses import JSONResponse

    from taskq.web.admin import create_router
    from taskq.web.admin._factory import _CsrfRoute  # pyright: ignore[reportPrivateUsage]  # Why: the static route class is this test's unit under test.

    class _ForeignHostSettings:
        admin_ui_frame_ancestors = "self"
        admin_ui_secure_cookies = False

    bundle = create_router(StubPool())
    dynamic_router = APIRouter(route_class=_CsrfRoute)

    @dynamic_router.get("/allowed")
    def allowed() -> JSONResponse:  # pyright: ignore[reportUnusedFunction]  # Why: registered through the FastAPI decorator.
        return JSONResponse({"ok": True})

    @dynamic_router.get("/refuse")
    def refuse() -> None:  # pyright: ignore[reportUnusedFunction]  # Why: registered through the FastAPI decorator.
        raise HTTPException(
            status_code=403,
            detail="refused",
            headers={"Content-Security-Policy": "script-src 'self'"},
        )

    app = FastAPI()
    app.state.settings = _ForeignHostSettings()
    app.include_router(bundle.router)
    app.include_router(dynamic_router)
    client = TestClient(app)

    ok = client.get("/allowed")
    assert ok.status_code == 200
    assert ok.headers["x-frame-options"] == "DENY"
    assert ok.headers.get_list("content-security-policy") == ["frame-ancestors 'none'"]
    cookie = next(
        line for line in ok.headers.get_list("set-cookie") if line.startswith("taskq_csrf_token=")
    )
    lowered = cookie.lower()
    assert "secure" in lowered and "httponly" in lowered and "samesite=strict" in lowered

    static = client.get("/static/no-such-asset.css")
    assert static.status_code == 404
    assert static.headers["x-frame-options"] == "DENY"
    assert static.headers.get_list("content-security-policy") == ["frame-ancestors 'none'"]

    refused = client.get("/refuse")
    assert refused.status_code == 403
    assert refused.headers["x-frame-options"] == "DENY"
    policies = refused.headers.get_list("content-security-policy")
    assert any("script-src 'self'" in policy for policy in policies)
    assert any("frame-ancestors 'none'" in policy for policy in policies)


def test_legacy_taskq_settings_on_app_state_drive_framing_and_cookie_policy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A legacy TaskQSettings instance on app.state.settings stays live input."""
    from taskq.settings import TaskQSettings

    from ._fixtures import legacy_wired_admin_app

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    settings = TaskQSettings.load_from_dict(
        {
            "TASKQ_ENVIRONMENT": "dev",
            "TASKQ_ADMIN_UI_FRAME_ANCESTORS": "self",
            "TASKQ_ADMIN_UI_SECURE_COOKIES": "true",
        }
    )
    app, _bundle = legacy_wired_admin_app(
        StubPool(), schema="taskq", base_path="/legacy", settings=settings
    )

    response = TestClient(app).get("http://testserver/legacy/queues")

    assert response.status_code == 200
    assert response.headers["x-frame-options"] == "SAMEORIGIN"
    assert response.headers.get_list("content-security-policy") == ["frame-ancestors 'self'"]
    cookie = next(
        line
        for line in response.headers.get_list("set-cookie")
        if line.startswith("taskq_csrf_token=")
    )
    assert "secure" in cookie.lower()


def test_shared_router_resolves_security_policy_from_each_app() -> None:
    """One router serves each app's live framing and cookie policy."""
    from taskq.settings import TaskQSettings
    from taskq.web.admin import create_router, setup_admin_state

    bundle = create_router(StubPool())
    apps: list[FastAPI] = []
    for frame_ancestors, secure_cookies in (("self", True), ("none", False)):
        app = FastAPI()
        setup_admin_state(app, bundle)
        app.state.taskq_settings = TaskQSettings.load_from_dict(
            {
                "TASKQ_ENVIRONMENT": "dev",
                "TASKQ_ADMIN_UI_FRAME_ANCESTORS": frame_ancestors,
                "TASKQ_ADMIN_UI_SECURE_COOKIES": str(secure_cookies).lower(),
            }
        )
        app.include_router(bundle.router)
        apps.append(app)

    responses = [TestClient(app).get("/queues") for app in apps]
    static_responses = [TestClient(app).get("/static/admin.css") for app in apps]
    router_errors = [
        [
            TestClient(app).request(method, path, headers={"Accept": "text/html"})
            for method, path in (("GET", "/no-such-page"), ("PUT", "/queues"))
        ]
        for app in apps
    ]

    assert [response.status_code for response in responses] == [200, 200]
    assert responses[0].headers["x-frame-options"] == "SAMEORIGIN"
    assert responses[0].headers["content-security-policy"] == "frame-ancestors 'self'"
    assert "Secure" in responses[0].headers["set-cookie"]
    assert responses[1].headers["x-frame-options"] == "DENY"
    assert responses[1].headers["content-security-policy"] == "frame-ancestors 'none'"
    assert "Secure" not in responses[1].headers["set-cookie"]
    assert [response.status_code for response in static_responses] == [200, 200]
    assert [response.headers["x-frame-options"] for response in static_responses] == [
        "SAMEORIGIN",
        "DENY",
    ]
    assert [[response.status_code for response in pair] for pair in router_errors] == [
        [404, 405],
        [404, 405],
    ]
    assert [
        [response.headers["x-frame-options"] for response in pair] for pair in router_errors
    ] == [["SAMEORIGIN", "SAMEORIGIN"], ["DENY", "DENY"]]
    assert [
        [response.headers["content-security-policy"] for response in pair] for pair in router_errors
    ] == [
        ["frame-ancestors 'self'", "frame-ancestors 'self'"],
        ["frame-ancestors 'none'", "frame-ancestors 'none'"],
    ]


def test_live_framing_policy_tightening_reaches_pages_and_router_errors(
    make_app: Callable[..., TestClient],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Replacing live settings tightens pages, 404 and 405 responses together."""
    from taskq.settings import TaskQSettings

    monkeypatch.setenv("TASKQ_ADMIN_UI_FRAME_ANCESTORS", "self")
    client = make_app()
    app = client.app
    assert isinstance(app, FastAPI)
    app.state.taskq_settings = TaskQSettings.load_from_dict(
        {
            "TASKQ_ENVIRONMENT": "dev",
            "TASKQ_ADMIN_UI_FRAME_ANCESTORS": "none",
        }
    )

    page = client.get("/queues")
    not_found = client.request("GET", "/no-such-page", headers={"Accept": "text/html"})
    method_not_allowed = client.request("PUT", "/queues", headers={"Accept": "text/html"})

    assert page.status_code == 200
    assert not_found.status_code == 404
    assert method_not_allowed.status_code == 405
    for response in (page, not_found, method_not_allowed):
        assert response.headers["x-frame-options"] == "DENY"
        assert response.headers.get_list("content-security-policy") == ["frame-ancestors 'none'"]
    for response in (not_found, method_not_allowed):
        assert response.headers["content-type"].startswith("text/html")


def test_scheme_mismatch_warning_latches_once_per_app(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Two apps keep independent scheme mismatch latches despite one static class."""
    from taskq.web.admin import create_router, setup_admin_state

    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")
    bundle = create_router(StubPool())
    apps: list[FastAPI] = []
    for _ in range(2):
        app = FastAPI()
        setup_admin_state(app, bundle)
        app.include_router(bundle.router)
        apps.append(app)

    for app in apps:
        client = TestClient(app)
        for _ in range(2):
            assert client.get("https://testserver/queues").status_code == 200

    events = [
        event
        for event in structlog_capture
        if event.get("event") == "admin-ui-cookie-scheme-mismatch"
    ]
    assert len(events) == 2
    runtimes = [app.state.taskq_runtime_state for app in apps]
    assert runtimes[0] is not runtimes[1]
    assert all(runtime.cookie_scheme_mismatch_warned for runtime in runtimes)


def test_nested_progress_responses_and_exceptions_carry_admin_framing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Nested progress responses and propagated HTTP exceptions stay unframeable."""
    from taskq.settings import TaskQSettings

    from ._fixtures import legacy_wired_admin_app

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    job_id = "00000000-0000-0000-0000-000000000001"
    settings = TaskQSettings.load_from_dict(
        {
            "TASKQ_ENVIRONMENT": "dev",
            "TASKQ_ADMIN_UI_FRAME_ANCESTORS": "self",
            "TASKQ_ADMIN_UI_SECURE_COOKIES": "false",
        }
    )
    pool = StubPool()
    pool.scripts["SELECT progress_state, progress_seq, status"] = [
        {"status": "running", "progress_seq": 4, "progress_state": {"step": 1}}
    ]
    app, _bundle = legacy_wired_admin_app(
        pool, schema="taskq", base_path="/legacy", settings=settings
    )
    client = TestClient(app)
    url = f"/legacy/jobs/api/job/{job_id}/state"

    ok = client.get(url)
    assert ok.status_code == 200
    assert ok.headers["x-frame-options"] == "SAMEORIGIN"
    assert ok.headers.get_list("content-security-policy") == ["frame-ancestors 'self'"]

    pool.scripts["SELECT progress_state, progress_seq, status"] = None
    missing = client.get(url)
    assert missing.status_code == 404
    assert missing.headers["x-frame-options"] == "SAMEORIGIN"
    assert missing.headers.get_list("content-security-policy") == ["frame-ancestors 'self'"]


def test_nested_progress_pool_readiness_errors_carry_fail_closed_framing() -> None:
    """A pool-readiness refusal before setup keeps the default framing policy."""
    from taskq.web.admin import create_router

    bundle = create_router(base_path="/admin")
    app = FastAPI()
    app.include_router(bundle.router, prefix="/admin")
    job_id = "00000000-0000-0000-0000-000000000001"

    response = TestClient(app).get(f"/admin/jobs/api/job/{job_id}/state")

    assert response.status_code == 503
    assert response.json() == {"detail": "postgres_unavailable"}
    assert response.headers["x-frame-options"] == "DENY"
    assert response.headers.get_list("content-security-policy") == ["frame-ancestors 'none'"]
