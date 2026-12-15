"""Structural UX pins for the admin UI.

Covers the navigation/IA and integration surfaces a visual pass cares about:
every page's nav active state, base_path awareness of links and redirects,
the styled history page, the workers table's header/cell alignment, the
pagination bar's disabled states, and the job-detail progress driver being
loaded in polling mode.
"""

import json
import re
from datetime import UTC, datetime
from html.parser import HTMLParser

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from fastapi import FastAPI  # Why: importorskip guard must precede.
from fastapi.testclient import TestClient

from taskq._ids import new_job_id, new_uuid
from taskq.web.admin import (  # Why: importorskip guard must precede.
    create_router,
    setup_admin_state,
)

from . import StubBackend, StubPool, _stub_job_row  # Why: importorskip guard must precede.

pytestmark = [pytest.mark.fastapi]
_PREFIX = "/taskq"

_PAGES: tuple[str, ...] = (
    "queues",
    "jobs",
    "dead-letters",
    "history",
    "workers",
    "actors",
    "batches",
    "schedules",
    "rate-limits",
    "reservations",
    "leader",
)


def _make_prefixed_app(stub_pool: StubPool, **router_kwargs: object) -> TestClient:
    """TestClient mounting the admin router under a prefix, host-app style.

    Mirrors how a hosting application mounts the bundle: ``base_path`` must
    match the ``include_router`` prefix so every template-built URL resolves.
    """
    bundle = create_router(stub_pool, base_path=_PREFIX, **router_kwargs)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix=_PREFIX)
    return TestClient(app)


def _nav_block(html: str) -> str:
    """Return the top nav's markup (the second <nav> on the page is a page-local tab strip)."""
    return html[html.find("<nav") : html.find("</nav>")]


def _active_nav_hrefs(nav: str) -> list[str]:
    """Hrefs of nav links carrying the active-state class pair."""
    import re

    pairs = re.findall(r'<a href="([^"]+)"\s+class="([^"]*)"', nav)
    return [href for href, cls in pairs if "border-blue-400" in cls]


# ── Navigation / ia ──────────────────────────────────────────────────────


@pytest.mark.parametrize("page", _PAGES)
def test_nav_active_state_marks_exactly_the_served_page(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool, page: str
) -> None:
    """Each page highlights exactly its own nav entry, under the mount prefix."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = _make_prefixed_app(stub_pool)
    resp = client.get(f"{_PREFIX}/{page}")
    assert resp.status_code == 200
    active = _active_nav_hrefs(_nav_block(resp.text))
    assert active == [f"{_PREFIX}/{page}"]


def test_nav_has_no_base_pathless_absolute_links(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool
) -> None:
    """No nav or page link points outside the mount prefix."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = _make_prefixed_app(stub_pool)
    for page in _PAGES:
        html = client.get(f"{_PREFIX}/{page}").text
        import re

        hrefs = re.findall(r'href="([^"]+)"', html)
        stray = [
            h
            for h in hrefs
            if h.startswith("/") and not h.startswith(_PREFIX) and not h.startswith("//")
        ]
        assert stray == [], f"{page} links outside the prefix: {stray}"


def test_the_mount_root_serves_the_fleet_console(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool
) -> None:
    """The mounted index renders the Fleet console in place, never a redirect,
    and highlights the Fleet tab while leaving the rest of the nav unlit."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = _make_prefixed_app(stub_pool)
    resp = client.get(f"{_PREFIX}/", follow_redirects=False)
    assert resp.status_code == 200
    assert resp.url.path == f"{_PREFIX}/"
    assert "Fleet overview" in resp.text
    assert _active_nav_hrefs(_nav_block(resp.text)) == [f"{_PREFIX}/"]


def test_the_fleet_tab_leads_the_navigation_beside_queues(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool
) -> None:
    """Fleet is the first nav tab and Queues sits next to it, so the console is
    the front door rather than a page an operator has to know the URL for."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = _make_prefixed_app(stub_pool)
    nav = _nav_block(client.get(f"{_PREFIX}/").text)
    hrefs = re.findall(r'href="([^"]+)"', nav)
    assert hrefs[:2] == [f"{_PREFIX}/", f"{_PREFIX}/queues"]


def test_the_fleet_console_is_a_titled_landmark(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool
) -> None:
    """The console's structure an operator's assistive technology reads: one
    main landmark and a level-two page heading."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = _make_prefixed_app(stub_pool)
    html = client.get(f"{_PREFIX}/").text
    assert html.count("<main") == 1
    assert '<h2 class="text-xl font-semibold tracking-tight mb-2">Fleet overview</h2>' in html


# ── History page styling ────────────────────────────────────────────────


def test_history_page_uses_the_shared_table_and_badge_styling(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool
) -> None:
    """The history page renders the same card/table chrome as the other list
    pages: it must ship class names the stylesheet defines, not
    semantic-HTML-only markup, which renders as unstyled browser defaults
    between the dark chrome and the footer."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = _make_prefixed_app(stub_pool)
    html = client.get(f"{_PREFIX}/history").text
    assert "bg-white dark:bg-slate-900" in html
    assert "rounded-lg px-4 py-2.5" in html  # metric-card chrome present
    for legacy in ("metrics-bar", "filter-form", "pagination-next", "badge-grey"):
        assert legacy not in html
    # the status-badge macro is the row renderer when rows exist
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]
    source = bundle.templates.loader.get_source(bundle.templates, "history.html")[0]  # pyright: ignore[reportOptionalMemberAccess]
    assert "status_badge(" in source


def test_history_page_renders_uuid_row_ids_from_real_rows(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool
) -> None:
    """A history row's id arrives as a uuid.UUID (the asyncpg decoder), not a
    string: slicing it directly raised TypeError and 500ed the page on the
    first render with data, which the empty-render test cannot see."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    from taskq._ids import new_uuid

    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]
    template = bundle.templates.get_template("history.html")
    job_id = new_uuid()
    html = template.render(
        jobs=[
            {
                "id": job_id,
                "actor": "send_email",
                "queue": "email",
                "status": "succeeded",
                "created_at": datetime.now(UTC),
                "started_at": datetime.now(UTC),
                "finished_at": datetime.now(UTC),
                "duration_ms": 1234.0,
                "attempt": 1,
                "max_attempts": 3,
                "retry_kind": "transient",
                "is_archived": True,
            }
        ],
        statuses=[],
        all_statuses=["succeeded", "failed"],
        actor_filter=None,
        queue_filter=None,
        has_next=False,
        next_cursor_at=None,
        next_cursor_id=None,
        summary={"succeeded": 1},
        total_display="1",
        success_rate=100.0,
        realtime_mode="polling",
        mode_label="polling mode",
    )
    assert str(job_id)[:8] in html


def test_history_filter_bar_top_aligns_so_expanding_chips_move_nothing(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool
) -> None:
    """The status combobox grows downward (chips and an overflow badge under its
    trigger). Bottom-aligning the filter row dragged every sibling control down
    with them the moment a status was selected; the row top-aligns instead, and
    the action buttons carry the label offset so they still line up with the
    inputs beside them."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = _make_prefixed_app(stub_pool)
    html = client.get(f"{_PREFIX}/history").text
    form = re.search(r'<form method="GET" action="[^"]*/history"[^>]*>', html)
    assert form is not None
    assert "items-start" in form.group(0), form.group(0)
    assert "items-end" not in form.group(0), form.group(0)
    # The label-less action buttons take the other cells' label line as margin
    # plus padding (1rem + 4px), so they sit on the inputs' line.
    assert '<div class="flex gap-2 mt-4 pt-1">' in html


def test_history_page_empty_state_is_styled_and_contrast_pinned(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool
) -> None:
    """The history empty state uses the readable slate-500/dark-slate-400 pair."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = _make_prefixed_app(stub_pool)
    html = client.get(f"{_PREFIX}/history").text
    assert "text-slate-500 dark:text-slate-400 text-sm" in html


# ── Workers table header/cell alignment ─────────────────────────────────


def test_workers_table_renders_headers_in_column_order(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool
) -> None:
    """The rendered table labels the columns in the same order as their cells."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]
    html = bundle.templates.get_template("workers.html").render(
        workers=[{"hostname": "worker-one", "pid": 101, "queues": [], "last_seen_at": ""}]
    )
    thead = re.search(r"<thead>(.*?)</thead>", html, re.S)
    assert thead is not None

    labels = [
        re.sub(r"<[^>]+>", "", header).strip()
        for header in re.findall(r"<th[^>]*>(.*?)</th>", thead.group(1), re.S)
    ]
    assert labels == [
        "Hostname",
        "PID",
        "Queues",
        "NOTIFY",
        "Liveness",
        "Last Seen",
        "Stall hotspots",
        "Running / Max",
        "Status",
    ]


# ── Worker detail page ──────────────────────────────────────────────────


def _script_worker_detail_row(pool: StubPool, worker_id: object) -> None:
    """Script the worker-detail route's three reads for one registered
    worker: its identity row, no running jobs, no live attempts."""
    pool.scripts["SELECT w.*, (ml.worker_id IS NOT NULL) AS is_leader"] = [
        {
            "id": worker_id,
            "hostname": "worker-one",
            "pid": 101,
            "queues": ["default"],
            "started_at": datetime.now(UTC),
            "last_seen_at": datetime.now(UTC),
            "metadata": "{}",
            "is_leader": False,
            "is_alive": True,
            "last_seen_age_s": 1.0,
            "running_jobs": 0,
        }
    ]
    pool.scripts["WHERE locked_by_worker = $1"] = []
    pool.scripts["WHERE worker_id = $1"] = []


def test_worker_detail_page_highlights_the_workers_nav_entry(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool
) -> None:
    """GET /workers/{worker_id} highlights the Workers tab, under the mount
    prefix — the detail route inherits its section's nav entry, not a
    page of its own."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    worker_id = new_uuid()
    _script_worker_detail_row(stub_pool, worker_id)
    client = _make_prefixed_app(stub_pool)
    resp = client.get(f"{_PREFIX}/workers/{worker_id}")
    assert resp.status_code == 200
    assert _active_nav_hrefs(_nav_block(resp.text)) == [f"{_PREFIX}/workers"]


def test_worker_detail_page_links_stay_inside_the_mount_prefix(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool
) -> None:
    """Every absolute link the worker page renders — All workers, the
    queue chips — resolves inside the mount prefix, host-app style."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    worker_id = new_uuid()
    _script_worker_detail_row(stub_pool, worker_id)
    client = _make_prefixed_app(stub_pool)
    resp = client.get(f"{_PREFIX}/workers/{worker_id}")
    assert resp.status_code == 200
    hrefs = re.findall(r'href="(/[^"#]*)"', resp.text)
    stray = [h for h in hrefs if not h.startswith(_PREFIX) and not h.startswith("//")]
    assert stray == [], f"worker detail links outside the prefix: {stray}"


def test_worker_detail_empty_states_use_contrast_pinned_text_classes(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool
) -> None:
    """Both worker-detail empty states (Running Jobs and Recent Attempts) must
    use the readable light/dark contrast pair (text-slate-500 dark:text-slate-400)
    rather than bare text-slate-400 (2.51:1 on slate-50 in light mode)."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    worker_id = new_uuid()
    _script_worker_detail_row(stub_pool, worker_id)
    client = _make_prefixed_app(stub_pool)
    resp = client.get(f"{_PREFIX}/workers/{worker_id}")
    assert resp.status_code == 200

    paragraphs: list[tuple[set[str], str]] = []

    class _ParagraphParser(HTMLParser):
        def __init__(self) -> None:
            super().__init__()
            self._current: tuple[set[str], list[str]] | None = None

        def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
            if tag == "p":
                classes = set((dict(attrs).get("class") or "").split())
                self._current = (classes, [])

        def handle_data(self, data: str) -> None:
            if self._current is not None:
                self._current[1].append(data)

        def handle_endtag(self, tag: str) -> None:
            if tag == "p" and self._current is not None:
                classes, parts = self._current
                paragraphs.append((classes, " ".join("".join(parts).split())))
                self._current = None

    _ParagraphParser().feed(resp.text)

    for expected_text in (
        "No running jobs held by this worker.",
        "No attempts recorded for this worker.",
    ):
        matches = [classes for classes, text in paragraphs if text == expected_text]
        assert len(matches) == 1, f"missing empty state {expected_text!r} in rendered page"
        classes = matches[0]
        assert "text-slate-500" in classes and "dark:text-slate-400" in classes, (
            f"empty state {expected_text!r} must use text-slate-500 dark:text-slate-400, "
            f"got {sorted(classes)!r}"
        )
        assert "text-slate-400" not in classes, (
            f"empty state {expected_text!r} still carries low-contrast light-mode text-slate-400"
        )


# ── Pagination bar ──────────────────────────────────────────────────────


def test_pagination_bar_renders_disabled_ends(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool
) -> None:
    """When only one end of the cursor is available the other renders as an
    aria-disabled control instead of vanishing, so the bar keeps its shape."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]
    env = bundle.templates
    source = env.loader.get_source(env, "_partials/job_table.html")[0]  # pyright: ignore[reportOptionalMemberAccess]
    assert source.count("aria-disabled") == 2


def test_pagination_and_sort_swaps_push_the_url(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool
) -> None:
    """Cursor and sort navigation are deep-linkable: htmx pushes the request
    URL so the filters/sort/page survive a reload and the back button works."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]
    env = bundle.templates
    source = env.loader.get_source(env, "_partials/job_table.html")[0]  # pyright: ignore[reportOptionalMemberAccess]
    assert source.count('hx-push-url="true"') == 3  # sort header macro + both page links
    jobs_source = env.loader.get_source(env, "jobs.html")[0]  # pyright: ignore[reportOptionalMemberAccess]
    assert 'hx-push-url="true"' in jobs_source  # the filter form


# ── Job detail progress driver ──────────────────────────────────────────


def _detail_job_data() -> dict[str, object]:
    """The minimal job mapping job_detail.html renders (test_jobs.py's shape)."""
    return {
        "id": "00000000-0000-0000-0000-000000000010",
        "actor": "sync_data",
        "queue": "default",
        "status": "running",
        "priority": 0,
        "attempt": 1,
        "max_attempts": 3,
        "retry_kind": "transient",
        "scheduled_at": "2025-01-01T00:00:00+00:00",
        "started_at": "2025-01-01T00:00:01+00:00",
        "finished_at": None,
        "error_class": None,
        "error_message": None,
        "error_traceback": None,
        "trace_id": None,
        "payload": "{}",
        "metadata": "{}",
    }


def test_job_detail_loads_the_progress_driver_in_polling_mode(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool
) -> None:
    """The progress script block renders without Redis too: realtime.js opens
    the SSE stream in real-time mode and polls the state endpoint otherwise,
    so gating the include on realtime_mode left no-Redis deployments with a
    progress section nothing ever updated. Its two inputs - the mounted URL
    prefix and the poll cadence - ride the inert JSON island beside it, the
    only place the driver reads them from."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS", "5.0")
    bundle = create_router(stub_pool, base_path=_PREFIX)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    template = bundle.templates.get_template("job_detail.html")
    html = template.render(job=_detail_job_data(), attempts=[], events=[])
    driver_tag = f'<script src="{_PREFIX}/static/realtime.js"></script>'
    driver_start = html.find(driver_tag)
    assert driver_start >= 0, "job_detail.html must load its prefixed external driver"
    island = re.search(
        r'<script id="taskq-job-detail-config" type="application/json">(.*?)</script>',
        html,
        re.S,
    )
    assert island is not None, "job_detail.html must render the driver's config island"
    assert json.loads(island.group(1)) == {"basePath": _PREFIX, "pollIntervalMs": 5000}
    assert island.start() < driver_start, (
        "the driver parses its island eagerly, so the island must be parsed first"
    )
    assert html[island.end() : driver_start].strip() == "", (
        "the config island must immediately precede the external driver"
    )


# ── SSE mode probe ──────────────────────────────────────────────────────


def test_sse_mode_endpoint_reports_absent_redis(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool
) -> None:
    """GET /sse/mode answers the page-render verdict through the same cached
    ping the pages use; with no redis client configured it is polling mode."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = _make_prefixed_app(stub_pool)
    resp = client.get(f"{_PREFIX}/sse/mode")
    assert resp.status_code == 200
    assert resp.json() == {"realtime": False}


def test_sse_mode_is_not_shadowed_by_the_topic_route(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool
) -> None:
    """The probe is registered before the {topic} catch-all: a route order
    regression would 400 the path the job-detail script polls."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]
    paths = [getattr(r, "path", None) for r in bundle.router.routes]  # pyright: ignore[reportUnknownVariableType]
    assert paths.index("/sse/mode") < paths.index("/sse/{topic}")


def test_unknown_sse_topic_still_400s(monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool) -> None:
    """Adding /sse/mode does not loosen the topic allowlist."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = _make_prefixed_app(stub_pool)
    resp = client.get(f"{_PREFIX}/sse/bogus")
    assert resp.status_code == 400


# ── Cancel redirect under a prefix ──────────────────────────────────────


def test_cancel_redirect_carries_the_base_path(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool
) -> None:
    """The cancel POST's 303 lands back on the job page inside the mount:
    the relative ../../ URL it used before only resolved at the root and
    climbed out of a prefixed mount into a 404 (or the host's routes)."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    jid = new_job_id()
    backend = StubBackend(job_row=_stub_job_row(jid))
    client = _make_prefixed_app(stub_pool, backend=backend)
    client.get(f"{_PREFIX}/queues")
    token = client.cookies.get("taskq_csrf_token", "")
    resp = client.post(
        f"{_PREFIX}/jobs/{jid}/cancel", data={"csrf_token": token}, follow_redirects=False
    )
    assert resp.status_code == 303
    assert resp.headers["location"] == f"{_PREFIX}/jobs/{jid}"


# ── Dark-mode first paint ───────────────────────────────────────────────


def test_dark_mode_boots_before_first_paint_from_the_external_chrome_script(
    monkeypatch: pytest.MonkeyPatch, stub_pool: StubPool
) -> None:
    """The chrome script in <head> reads the same localStorage key the
    toggle persists to, so a dark-mode navigation does not flash white while
    waiting for Alpine to boot. It is an external /static script loaded after
    the status-classes island and before the stylesheet and Alpine: a strict
    host script-src 'self' blocks inline scripts."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = _make_prefixed_app(stub_pool)
    html = client.get(f"{_PREFIX}/queues").text
    head = html[: html.find("</head>")]
    chrome_tag = f'<script src="{_PREFIX}/static/chrome.js"></script>'
    assert chrome_tag in head, "the chrome script must load in <head>, before first paint"
    assert head.find('<script id="taskq-status-classes"') < head.find(chrome_tag)
    assert head.find(chrome_tag) < head.find("/static/admin.css")
    assert head.find(chrome_tag) < head.find("/static/alpine.min.js")
    assert client.get(f"{_PREFIX}/static/chrome.js").status_code == 200
