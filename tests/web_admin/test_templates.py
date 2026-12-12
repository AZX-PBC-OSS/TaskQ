"""Tests for base template rendering and static file serving, including the
static path-traversal refusal."""

import json
import re
from collections.abc import Callable
from typing import Any

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from pathlib import Path

from jinja2 import nodes as jinja2_nodes

from taskq.web.admin import create_router

from . import ServedPage, _StubPool
from ._fixtures import UnreachablePgPool

pytestmark = [pytest.mark.fastapi]


def _render_base(
    monkeypatch: pytest.MonkeyPatch,
    pool: _StubPool,
    realtime_mode: str = "polling",
    mode_label: str = "polling mode",
    suppress_refresh: bool = False,
) -> str:
    """Render _base.html with the given realtime_mode/mode_label and return the HTML string."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("_base.html")
    return template.render(
        realtime_mode=realtime_mode,
        mode_label=mode_label,
        suppress_refresh=suppress_refresh,
    )


def _render_base_with_poll_interval(
    monkeypatch: pytest.MonkeyPatch, pool: _StubPool, poll_interval_ms: int
) -> str:
    """Render _base.html with an overridden poll_interval_ms (a template
    variable beats the env global, which is how the factory injects it)."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("_base.html")
    return template.render(
        realtime_mode="polling", mode_label="polling mode", poll_interval_ms=poll_interval_ms
    )


def test_base_template_polling_mode_shows_badge_and_meta_refresh(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """Polling mode: badge reads 'polling mode' and meta refresh is present."""
    html = _render_base(monkeypatch=monkeypatch, pool=stub_pool)
    assert "polling mode" in html
    assert '<meta http-equiv="refresh" content="2">' in html


def test_base_template_realtime_mode_shows_badge_no_meta_refresh(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """Real-time mode: badge reads 'real-time mode' and a page that owns its
    own refresh transport (suppress_refresh) renders no meta refresh.

    The suppression is per-page, not badge-keyed: the meta refresh is a
    page with no JS machinery's only liveness, so the badge mode alone
    never removes it (the render pins in test_admin_page_render_pins.py
    hold the matrix - the pages without a transport keep the meta refresh
    in every mode)."""
    html = _render_base(
        monkeypatch,
        stub_pool,
        realtime_mode="realtime",
        mode_label="real-time mode",
        suppress_refresh=True,
    )
    assert "real-time mode" in html
    assert '<meta http-equiv="refresh"' not in html


def test_base_template_contains_htmx_script_tag(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """DoD: _base.html includes an HTMX script tag referencing the /static/ path."""
    html = _render_base(monkeypatch=monkeypatch, pool=stub_pool)
    assert '<script src="/static/htmx.min.js"></script>' in html


def test_base_template_chrome_carries_no_alpine_directives(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """The chrome's own controls are plain HTML and the external script: an
    Alpine binding here has no x-data root on inherited pages and would render
    inert."""
    html = _render_base(monkeypatch=monkeypatch, pool=stub_pool)
    page = ServedPage()
    page.feed(html)
    page.close()
    assert page.directives == [], f"_base.html carries Alpine directives: {page.directives}"


@pytest.mark.parametrize(
    ("markup", "expected"),
    [
        ('<div :class="active"></div>', [(":class", "active")]),
        ('<div :class.camel="active"></div>', [(":class.camel", "active")]),
        ('<button :aria-expanded="open"></button>', [(":aria-expanded", "open")]),
        ('<button x-on:click="toggle"></button>', [("x-on:click", "toggle")]),
        ('<button x-on:click.prevent="toggle"></button>', [("x-on:click.prevent", "toggle")]),
        ('<div x-bind:class="active"></div>', [("x-bind:class", "active")]),
        ('<div x-show.important="open"></div>', [("x-show.important", "open")]),
        ('<button @click.stop="toggle"></button>', [("@click.stop", "toggle")]),
        ('<button x-ref="trigger"></button>', [("x-ref", "trigger")]),
        (
            '<button type="button" data-theme-toggle aria-label="Toggle" hx-get="/jobs"></button>',
            [],
        ),
    ],
    ids=[
        "shorthand-bind",
        "shorthand-bind-modifier",
        "shorthand-aria-bind",
        "x-on",
        "x-on-modifier",
        "x-bind",
        "x-show-modifier",
        "shorthand-on-modifier",
        "x-ref",
        "plain-html-and-htmx",
    ],
)
def test_served_page_extracts_all_alpine_directive_forms(
    markup: str, expected: list[tuple[str, str | None]]
) -> None:
    """The shared HTMLParser grammar detects shorthand, colon-targeted, and
    modifier-bearing Alpine directives while ignoring ordinary HTML/HTMX."""
    page = ServedPage()
    page.feed(markup)
    page.close()
    assert page.directives == expected


def test_base_template_theme_toggle_is_a_native_button_with_frame_zero_icons(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
    make_app: Callable[..., Any],
) -> None:
    """The toggle stays a keyboard-operable button with an accessible name,
    and both icon states are plain CSS visibility so the correct one shows on
    frame 0 without waiting for a script. The rules live in the compiled
    stylesheet the page links — not an inline <style> block, which a strict
    host style-src 'self' blocks."""
    html = _render_base(monkeypatch=monkeypatch, pool=stub_pool)
    button = re.search(r"<button[^>]*data-theme-toggle[^>]*>(.*?)</button>", html, re.S)
    assert button is not None, "the theme toggle must be a button carrying the data hook"
    start_tag = button.group(0)[: button.group(0).index(">") + 1]
    assert 'type="button"' in start_tag, "the toggle must not submit a surrounding form"
    assert 'aria-label="Toggle dark mode"' in start_tag, (
        "the icon-only toggle needs an accessible name"
    )
    assert 'aria-pressed="false"' in start_tag, (
        "the toggle exposes pressed state for assistive technology"
    )
    assert '<span class="theme-toggle-sun">☀</span>' in button.group(1)
    assert '<span class="theme-toggle-moon">☾</span>' in button.group(1)

    # Judge the rules where the browser gets them: the served stylesheet the
    # rendered page links. The minifier may merge selectors sharing a block
    # (e.g. `.theme-toggle-moon,.dark .theme-toggle-sun`), so the selector is
    # matched only up to the rule's opening brace.
    link = re.search(r'<link rel="stylesheet" href="([^"]+)">', html)
    assert link is not None, "the chrome must link the compiled stylesheet"
    stylesheet = make_app().get(link.group(1))
    assert stylesheet.status_code == 200
    for rule in (
        r"\.theme-toggle-sun[^{]*\{\s*display:\s*inline\b",
        r"\.theme-toggle-moon[^{]*\{\s*display:\s*none\b",
        r"\.dark\s+\.theme-toggle-sun[^{]*\{\s*display:\s*none\b",
        r"\.dark\s+\.theme-toggle-moon[^{]*\{\s*display:\s*inline\b",
    ):
        assert re.search(rule, stylesheet.text), f"the toggle's frame-0 rule is missing: {rule}"


def test_compiled_stylesheet_preserves_the_base_chrome_behaviour_rules(
    make_app: Callable[..., Any],
) -> None:
    """Moving the base rules to CSS must not drop their observable behaviour.

    These are served bytes rather than source text, so a failed build or an
    omitted rule fails here even when the template still links the stylesheet.
    """
    stylesheet = make_app().get("/static/admin.css")
    assert stylesheet.status_code == 200
    rules = {
        "cloaked content stays hidden": r"\[x-cloak\]\s*\{\s*display:\s*none\s*!important",
        "idle HTMX indicators stay hidden and transition": (
            r"\.htmx-indicator\s*\{[^}]*\bopacity:\s*0\b[^}]*"
            r"\btransition:\s*opacity\s+(?:200ms|0?\.2s)\s+ease-in"
        ),
        "active HTMX indicators become visible": (
            r"\.htmx-request(?:\s+\.htmx-indicator|\.htmx-indicator)[^{]*"
            r"\{\s*opacity:\s*1\b"
        ),
        "job rows transition their highlight": (
            r"\.job-row\s*\{[^}]*\btransition:\s*background-color\s+0?\.3s\b"
        ),
        "new job rows carry the original highlight colour": (
            r"\.job-row\.new-row\s*\{[^}]*\bbackground-color:\s*"
            r"(?:rgba\(\s*59\s*,\s*130\s*,\s*246\s*,\s*0?\.08\s*\)|#3b82f614)(?=[;}])"
        ),
        "slide-down keyframes retain both endpoints": (
            r"@keyframes\s+slide-down\s*\{.*?opacity:\s*0\b.*?"
            r"translateY\(-8px\).*?opacity:\s*1\b.*?translateY\(0\)"
        ),
        "slide-down animation references those keyframes": (
            r"\.animate-slide-down\s*\{[^}]*\banimation:\s*0?\.3s\s+ease-out\s+slide-down"
        ),
        "progress bars transition their width": (
            r"\.progress-bar\s*\{\s*transition:\s*width\s+0?\.4s\b"
        ),
    }
    for behaviour, pattern in rules.items():
        assert re.search(pattern, stylesheet.text, re.S), (
            f"the compiled stylesheet no longer ensures {behaviour}"
        )


def test_base_template_renders_no_inline_style_element(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """The chrome's rules ship in the compiled stylesheet: an inline <style>
    element in the base layout would break a strict host style-src 'self' on
    every admin page, so none is rendered."""
    html = _render_base(monkeypatch=monkeypatch, pool=stub_pool)
    assert "<style" not in html, html[html.index("<style") : html.index("<style") + 120]


def test_base_template_htmx_config_disables_indicator_style_injection(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """HTMX injects an inline <style> for its indicators at ready time unless
    the page hands it a config that switches that off, and a strict host
    style-src 'self' blocks the injected block. Judged by the config value the
    vendored build reads, not by the meta's spelling: reformatting the tag is
    not a regression."""
    html = _render_base(monkeypatch=monkeypatch, pool=stub_pool)
    page = ServedPage()
    page.feed(html)
    page.close()
    assert page.htmx_config is not None, "the base layout must configure HTMX"
    assert json.loads(page.htmx_config)["includeIndicatorStyles"] is False


def test_meta_refresh_delay_is_floored_at_one_second(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """The refresh delay is evaluated against the BROWSER's clock and the
    browser honors ``content="0"`` as "reload immediately": a sub-second
    admin_ui_polling_interval_seconds (the setting admits 0.1) would
    floor to 0 and render a reload storm. The render clamps the delay to
    at least one whole second."""
    html = _render_base_with_poll_interval(monkeypatch, stub_pool, poll_interval_ms=500)
    assert '<meta http-equiv="refresh" content="1">' in html, html


def test_meta_refresh_delay_floors_millisecond_remainder(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """A delay that is not a whole number of seconds floors (1500 ms -> 1),
    never rounds up past what the operator configured."""
    html = _render_base_with_poll_interval(monkeypatch, stub_pool, poll_interval_ms=1500)
    assert '<meta http-equiv="refresh" content="1">' in html, html


# ── the error pages' refresh transport ───────────────────────────────────
#
# The meta refresh is a page's liveness, but a refusal is a settled answer:
# reloading a 4xx every poll interval turned an error report into an infinite
# reload loop. Only the branded outage page retries, because the database may
# come back - and it retries at the interval its ``Retry-After`` announces, so
# the browser and a script are told the same thing.


def test_a_settled_refusal_renders_no_meta_refresh(make_app: Callable[..., Any]) -> None:
    """Rendered 4xx pages never reload themselves."""
    client = make_app()

    refused_filter = client.get(
        "/jobs", params={"status": "pendng"}, headers={"Accept": "text/html"}
    )
    missing = client.get("/no-such-page", headers={"Accept": "text/html"})

    assert (refused_filter.status_code, missing.status_code) == (400, 404)
    for response in (refused_filter, missing):
        assert '<meta http-equiv="refresh"' not in response.text, response.text[:400]


def test_the_outage_page_refreshes_at_its_retry_after(make_app: Callable[..., Any]) -> None:
    """The branded 503 retries at the delay its ``Retry-After`` announces."""
    response = make_app(pool=UnreachablePgPool()).get("/queues", headers={"Accept": "text/html"})

    assert response.status_code == 503
    assert response.headers["retry-after"] == "5"
    assert '<meta http-equiv="refresh" content="5">' in response.text, response.text[:400]


# ── the sso logout control is a POST form carrying the session-bound token ─


def test_base_template_renders_no_logout_control_without_an_sso_session(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """No SSO session on the request → no Sign out control at all: a control
    that posts to /logout on a deployment where no SSO backend is mounted is
    a button that 404s."""
    html = _render_base(monkeypatch=monkeypatch, pool=stub_pool)
    assert "Sign out" not in html
    assert "/logout" not in html


def test_base_template_renders_logout_as_a_post_form_with_the_session_bound_token(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """With an SSO session on the request, the control must be a POST form
    whose hidden field carries the session-bound logout token, a plain link
    (GET) is exactly the shape the logout hardening removed."""
    from taskq.web.admin.auth import (
        _session,  # pyright: ignore[reportPrivateUsage]  # Why: the ContextVar the auth dependency arms is what the template global reads.
    )

    token = _session._sso_logout_token.set("test-logout-token")
    try:
        html = _render_base(monkeypatch=monkeypatch, pool=stub_pool)
    finally:
        _session._sso_logout_token.reset(token)

    assert "Sign out" in html
    assert '<form method="post" action="/logout" class="m-0">' in html
    assert '<input type="hidden" name="csrf_token" value="test-logout-token">' in html
    # No bare GET link to /logout anywhere in the chrome.
    assert 'href="/logout"' not in html


def test_base_template_contains_css_stylesheet_link(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """DoD: _base.html links to local /static/admin.css."""
    html = _render_base(monkeypatch=monkeypatch, pool=stub_pool)
    assert "/static/admin.css" in html


def test_base_template_contains_navigation_links(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """DoD: nav contains links to all required pages."""
    html = _render_base(monkeypatch=monkeypatch, pool=stub_pool)
    for path in [
        "/queues",
        "/jobs",
        "/history",
        "/workers",
        "/actors",
        "/batches",
        "/schedules",
        "/rate-limits",
        "/reservations",
        "/leader",
        "/workflows",
    ]:
        assert f'href="{path}"' in html


def test_base_template_hides_the_workflows_tab_when_the_surface_is_disabled(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """A workflows-disabled mount serves no /workflows route, so the tab that
    would lead there is not rendered either."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool, enable_workflows=False)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.

    html = bundle.templates.get_template("_base.html").render(
        realtime_mode="polling", mode_label="polling mode", suppress_refresh=False
    )

    assert 'href="/workflows"' not in html
    assert ">Workflows</a>" not in html
    assert 'href="/queues"' in html, "the rest of the navigation is unchanged"


def test_base_template_uses_semantic_elements(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """DoD: HTML uses semantic elements: <header>, <nav>, <main>, <footer>."""
    html = _render_base(monkeypatch=monkeypatch, pool=stub_pool)
    for tag in [
        "<header",
        "</header>",
        "<nav",
        "</nav>",
        "<main",
        "</main>",
        "<footer",
        "</footer>",
    ]:
        assert tag in html


def test_base_template_has_content_block_slot(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """DoD: _base.html provides a {% block content %} slot."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    source = env.loader.get_source(env, "_base.html")[0]  # pyright: ignore[reportOptionalMemberAccess, reportUnknownMemberType]  # Why: loader is set by create_router; assert env is not None covers it.
    ast = env.parse(source)  # pyright: ignore[reportUnknownMemberType]  # Why: env.parse returns Template; Jinja2 API contract is well-known.
    block_names = [node.name for node in ast.find_all(jinja2_nodes.Block)]  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]  # Why: jinja2 AST traversal; find_all returns Block nodes with .name attribute.
    assert "content" in block_names


def test_static_file_serves_admin_css(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """DoD: GET /static/admin.css returns HTTP 200 with CSS content type."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/static/admin.css")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 200  # pyright: ignore[reportUnknownVariableType]
    ct = response.headers.get("content-type", "")  # pyright: ignore[reportUnknownVariableType]
    assert "css" in ct


def test_static_file_returns_200_for_existing_file(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """GET /static/htmx.min.js returns HTTP 200 with correct Content-Type."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/static/htmx.min.js")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 200  # pyright: ignore[reportUnknownVariableType]
    ct = response.headers.get("content-type", "")  # pyright: ignore[reportUnknownVariableType]
    assert (
        "javascript" in ct
    )  # DoD says application/javascript but Python mimetypes returns text/javascript (RFC 9239); both are valid JS media types


def test_static_file_returns_404_for_nonexistent(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """GET /static/nonexistent.js returns HTTP 404."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/static/nonexistent.js")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 404  # pyright: ignore[reportUnknownVariableType]


def test_static_file_path_traversal_returns_404(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """GET /static/../admin.py (path traversal) returns HTTP 404, not 200."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/static/../admin/__init__.py")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 404  # pyright: ignore[reportUnknownVariableType]


def test_static_file_rejects_sibling_directory_with_shared_prefix(tmp_path: Path) -> None:
    """A sibling directory whose name shares a string prefix with static_dir is rejected.

    Regression for the unsafe ``str.startswith`` traversal check: a request
    that resolves to ``<parent>/static_evil/...`` would pass a naive
    ``startswith("<parent>/static")`` guard because the string prefix matches,
    even though the path is outside the static directory. ``is_relative_to``
    correctly rejects it.

    The ``..`` segment is URL-encoded as ``%2e%2e`` so the HTTP client does not
    normalise it away before it reaches the route handler.
    """
    from fastapi import APIRouter, FastAPI
    from fastapi.testclient import TestClient

    from taskq.web.admin._static import register

    static_dir = tmp_path / "static"
    static_dir.mkdir()
    (static_dir / "real.css").write_text("body { }")

    sibling = tmp_path / "static_evil"
    sibling.mkdir()
    secret = sibling / "secret.txt"
    secret.write_text("secret")

    app = FastAPI()
    router = APIRouter()
    register(router, static_dir)
    app.include_router(router)

    client = TestClient(app)
    # Resolves to <tmp_path>/static_evil/secret.txt - outside static_dir but
    # shares the "/static" string prefix. %2e%2e avoids client-side path
    # normalisation so the traversal reaches the handler.
    response = client.get("/static/%2e%2e/static_evil/secret.txt")  # pyright: ignore[reportUnknownVariableType]
    assert response.status_code == 404  # pyright: ignore[reportUnknownVariableType]

    # Sanity: a legitimate file inside static_dir still serves.
    response = client.get("/static/real.css")  # pyright: ignore[reportUnknownVariableType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownVariableType]
