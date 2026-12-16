"""Hostile-input and exhaustive-coverage pins for the admin pages' render
contracts - the hardening tier over ``test_admin_page_render_pins.py``,
pinning the seams its matrix left thin:

1. the refresh-transport matrix, EXHAUSTIVE: every served page (the
   render pins covered only part of the matrix - some realtime cells
   were pinned through a monkeypatch that FastAPI's ``Depends`` never
   reads, so they were vacuous, and the jobs page, queue detail, and
   batch detail had no pin in either mode) - each cell pinned to its
   EXACT transport, forced through the real seam
   (``_factory.get_realtime_mode``, the function ``get_realtime_ctx``
   looks up at call time);
2. inline JavaScript: no served page ships ``on*=`` handlers or an inline
   executable ``<script>``, and the destructive-action confirms ride
   escaped data attributes plus the external chrome script's delegated
   submit listener;
3. the tojson edges: the ``</script>`` break-out and the entity
   round-trip on the jobs page's inert config island, and the job detail
   page's island, which carries the mounted prefix unescaped;
4. the cap's uniformity: one LIMIT value across every capped surface, and
   a truncation notice on every capped render that says so;
5. the offline pin: every page's script graph must be LOCAL (lucide was
   still loaded from unpkg, and a CDN script renders every icon as an
   empty ``<i>`` again on the air-gapped deployment), and the
   prefix-deployment walk must cover the URL-bearing attributes
   ``src``/``href`` alone miss (``action``, ``hx-get``, ``sse-connect``).
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("fastapi")

from fastapi import FastAPI
from fastapi.testclient import TestClient

from taskq.web.admin import create_router, setup_admin_state

from . import RedisProbe, StubBackend, StubPool, StubRecord
from .test_admin_page_render_pins import _ClockConn, _ClockPool

pytestmark = [pytest.mark.fastapi]


# ── scripted connections ──────────────────────────────────────────────────


def _job_row(job_id: str) -> StubRecord:
    return StubRecord(
        id=job_id,
        actor="send_email",
        queue="default",
        status="running",
        priority=0,
        attempt=1,
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=datetime(2026, 9, 27, 12, 0, 0, tzinfo=UTC),
        started_at=datetime(2026, 9, 27, 12, 0, 1, tzinfo=UTC),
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
        lock_expires_at=datetime(2026, 9, 27, 12, 5, 0, tzinfo=UTC),
        cancel_requested_at=None,
        cancel_phase=0,
    )


_JOB_ID = "0198e2a7-9c1b-7c6a-b2f5-3f4a5b6c7d8e"
_BATCH_ID = "00000000-0000-0000-0000-000000000001"
_WORKER_ID = "00000000-0000-0000-0000-000000000002"


def _make_client(pool: Any, *, base_path: str = "", redis_client: Any = None) -> TestClient:
    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool and Redis boundary.
        pool,
        base_path=base_path,
        backend=StubBackend(),
        redis_client=redis_client,
    )
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    return TestClient(app)


# ── 1. the refresh-transport matrix, exhaustive ───────────────────────────
#
# The earlier matrix had holes: the 8 no-transport pages were
# pinned in "real-time mode" via _force_realtime, which setattr's a module
# attribute FastAPI's Depends-captured callable never reads - those cells
# rendered in polling mode and the pin held trivially. /jobs and the two
# detail pages (queue, batch) had no served-page pin in any mode. Every
# cell here is pinned to its exact transport, with the mode forced through
# the seam the dependency chain actually calls.


# page → (polling transport, realtime transport). Transports are named by
# the rendered evidence: "meta" = the meta refresh tag, "htmx" = an
# hx-trigger="every" poll, "admin.js" / "realtime.js" = that script tag.
_MATRIX: dict[str, tuple[dict[str, bool], dict[str, bool]]] = {
    "/queues": (
        {"meta": True, "htmx": False, "admin.js": False, "realtime.js": False},
        {"meta": False, "htmx": True, "admin.js": False, "realtime.js": False},
    ),
    # /queues/{queue} hosts the live max_concurrent editor (#queue-capacity) and
    # intentionally suppresses meta-refresh so operator input is never wiped.
    "/queues/default": (
        {"meta": False, "htmx": False, "admin.js": False, "realtime.js": False},
        {"meta": False, "htmx": False, "admin.js": False, "realtime.js": False},
    ),
    "/jobs": (
        {"meta": False, "htmx": False, "admin.js": True, "realtime.js": False},
        {"meta": False, "htmx": False, "admin.js": True, "realtime.js": False},
    ),
    f"/jobs/{_JOB_ID}": (
        {"meta": False, "htmx": False, "admin.js": False, "realtime.js": True},
        {"meta": False, "htmx": False, "admin.js": False, "realtime.js": True},
    ),
    # /history owns its filter state, not a refresh: admin.js drives the status
    # combobox, and a meta refresh every poll interval would wipe filter text
    # the operator is typing and close the dropdown mid-selection (the
    # dead-letter pages' rule). The page's table is refreshed by the operator's
    # own filter submit.
    "/history": (
        {"meta": False, "htmx": False, "admin.js": True, "realtime.js": False},
        {"meta": False, "htmx": False, "admin.js": True, "realtime.js": False},
    ),
    "/workers": (
        {"meta": True, "htmx": False, "admin.js": False, "realtime.js": False},
        {"meta": True, "htmx": False, "admin.js": False, "realtime.js": False},
    ),
    f"/workers/{_WORKER_ID}": (
        {"meta": True, "htmx": False, "admin.js": False, "realtime.js": False},
        {"meta": True, "htmx": False, "admin.js": False, "realtime.js": False},
    ),
    "/leader": (
        {"meta": True, "htmx": False, "admin.js": False, "realtime.js": False},
        {"meta": True, "htmx": False, "admin.js": False, "realtime.js": False},
    ),
    "/actors": (
        {"meta": True, "htmx": False, "admin.js": False, "realtime.js": False},
        {"meta": True, "htmx": False, "admin.js": False, "realtime.js": False},
    ),
    "/batches": (
        {"meta": True, "htmx": False, "admin.js": False, "realtime.js": False},
        {"meta": True, "htmx": False, "admin.js": False, "realtime.js": False},
    ),
    f"/batches/{_BATCH_ID}": (
        {"meta": True, "htmx": False, "admin.js": False, "realtime.js": False},
        {"meta": True, "htmx": False, "admin.js": False, "realtime.js": False},
    ),
    "/schedules": (
        {"meta": True, "htmx": False, "admin.js": False, "realtime.js": False},
        {"meta": True, "htmx": False, "admin.js": False, "realtime.js": False},
    ),
    "/rate-limits": (
        {"meta": True, "htmx": False, "admin.js": False, "realtime.js": False},
        {"meta": True, "htmx": False, "admin.js": False, "realtime.js": False},
    ),
    "/reservations": (
        {"meta": True, "htmx": False, "admin.js": False, "realtime.js": False},
        {"meta": True, "htmx": False, "admin.js": False, "realtime.js": False},
    ),
}

_EVIDENCE = {
    "meta": 'http-equiv="refresh"',
    "htmx": 'hx-trigger="every',
    "admin.js": "static/admin.js",
    "realtime.js": "static/realtime.js",
}


def _cell_violations(html: str, expected: dict[str, bool]) -> list[str]:
    found = {name: marker in html for name, marker in _EVIDENCE.items()}
    violations = []
    for transport, should in expected.items():
        if found[transport] != should:
            violations.append(f"{transport} rendered={found[transport]} expected={should}")
    return violations


@pytest.mark.parametrize("page", sorted(_MATRIX), ids=str)
def test_refresh_matrix_polling_cell(page: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """POLLING mode: every page's exact transport, pinned."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = _make_client(_ClockPool(_ClockConn(fetchrow=_job_row(_JOB_ID))))
    html = client.get(page).text
    violations = _cell_violations(html, _MATRIX[page][0])
    assert not violations, f"{page} (polling): {'; '.join(violations)}"


@pytest.mark.parametrize("page", sorted(_MATRIX), ids=str)
def test_refresh_matrix_realtime_cell(page: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """REALTIME mode: every page's exact transport, pinned - through the
    real mode seam, so a regression that re-keys suppression on the badge
    (the frozen-page bug) trips the pin instead of sailing through."""
    import taskq.web.admin._factory as factory_module

    async def _realtime(redis_client: object | None, health_cache: object) -> tuple[str, str]:
        return ("realtime", "real-time mode")

    monkeypatch.setattr(factory_module, "get_realtime_mode", _realtime)
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = _make_client(_ClockPool(_ClockConn(fetchrow=_job_row(_JOB_ID))))
    html = client.get(page).text
    badge = re.search(r'data-mode="([^"]+)"', html)
    assert badge is not None and badge.group(1) == "realtime", (
        f"{page} must have rendered in REALTIME mode (got {badge and badge.group(1)!r}): "
        "a pin that silently renders polling mode proves nothing"
    )
    violations = _cell_violations(html, _MATRIX[page][1])
    assert not violations, f"{page} (realtime): {'; '.join(violations)}"


def test_degraded_mode_refreshes_like_polling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The badge's THIRD state (polling-degraded) is a polling mode: the
    meta refresh runs and no page's JS poll takes it over - except the
    filter-driven pages, which own their input state rather than a refresh.
    """
    import taskq.web.admin._factory as factory_module

    async def _degraded(redis_client: object | None, health_cache: object) -> tuple[str, str]:
        return ("polling-degraded", "polling mode (Redis unavailable)")

    monkeypatch.setattr(factory_module, "get_realtime_mode", _degraded)
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = _make_client(_ClockPool(_ClockConn(fetchrow=_job_row(_JOB_ID))))
    for page in ("/queues", "/jobs", f"/jobs/{_JOB_ID}", "/history"):
        html = client.get(page).text
        badge = re.search(r'data-mode="([^"]+)"', html)
        assert badge is not None and badge.group(1) == "polling-degraded", page
        if page == "/queues":
            assert 'http-equiv="refresh"' in html, page
            assert 'hx-trigger="every' not in html, page
        elif page == "/history":
            assert 'http-equiv="refresh"' not in html, (
                "a filter-driven page must not reload out from under a typed filter"
            )
            assert "static/admin.js" in html, page
        else:
            assert 'http-equiv="refresh"' not in html, (
                f"{page} owns its transport in every mode; a meta refresh "
                f"alongside it in degraded mode is the double-fetch"
            )


@pytest.mark.parametrize(
    ("page", "expected_target"),
    [
        ("/queues", "/queues"),
        ("/insights?window=1h&per_actor=true", "/insights?window=1h&per_actor=true"),
    ],
    ids=["queues", "insights-with-selections"],
)
def test_an_htmx_poll_hands_a_degraded_page_back_to_polling(
    page: str, expected_target: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A realtime page whose Redis fails must navigate once to install the
    polling transport; a fragment without ``hx-get`` would otherwise stop
    every later refresh."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    redis = RedisProbe(reachable=True)
    client = _make_client(
        _ClockPool(_ClockConn(fetchrow=_job_row(_JOB_ID))),
        redis_client=redis,
    )
    assert 'hx-trigger="every' in client.get(page).text
    redis._reachable = False  # pyright: ignore[reportPrivateUsage]  # Why: the test double owns this reachability switch.
    app = client.app
    assert isinstance(app, FastAPI)
    app.state.taskq_redis_health_cache.invalidate()

    tick = client.get(page, headers={"HX-Request": "true"}, follow_redirects=False)

    assert tick.status_code == 200
    assert tick.headers["hx-redirect"] == expected_target
    degraded = client.get(expected_target)
    assert 'http-equiv="refresh"' in degraded.text
    assert 'hx-trigger="every' not in degraded.text


@pytest.mark.parametrize(
    "page",
    [
        "/queues",
        "/insights?window=1h&per_actor=true",
        "/?window=6h&live=on",
    ],
    ids=["queues", "insights-with-selections", "fleet-with-selections"],
)
def test_degraded_refresh_handoff_encodes_an_internationalized_mount(
    page: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An internationalized mount's handoff is a URL, not raw header text.

    ASGI response headers are Latin-1. The encoded target must remain a working
    admin URL that installs the polling transport after Redis degrades.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    mount = "/tâskq"
    redis = RedisProbe(reachable=True)
    pool = (
        StubPool() if page.startswith("/?") else _ClockPool(_ClockConn(fetchrow=_job_row(_JOB_ID)))
    )
    bundle = create_router(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        pool, base_path=mount, redis_client=redis
    )
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix=mount)
    client = TestClient(app, raise_server_exceptions=False)
    assert 'hx-trigger="every' in client.get(f"{mount}{page}").text
    redis._reachable = False  # pyright: ignore[reportPrivateUsage]  # Why: the test double owns this reachability switch.
    app.state.taskq_redis_health_cache.invalidate()

    tick = client.get(f"{mount}{page}", headers={"HX-Request": "true"})

    assert tick.status_code == 200, tick.text[:400]
    target = f"/t%C3%A2skq{page}"
    assert tick.headers["hx-redirect"] == target
    degraded = client.get(target)
    assert degraded.status_code == 200, degraded.text[:400]
    assert 'http-equiv="refresh"' in degraded.text
    assert 'hx-trigger="every' not in degraded.text


# ── 2. no served page ships an inline event handler ───────────────────────


def test_no_page_serves_an_inline_event_handler(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every rendered page, probed with hostile stored data (a bucket name
    carrying a JS-string breakout), must ship zero inline ``on*=`` handlers.
    Confirmation values ride escaped data attributes and the external chrome
    listener, never inline JavaScript strings."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET", "true")

    class _HostileConn(_ClockConn):
        """fail-closed-exempt: the hostile-input injection: metacharacter rows no honest writer produces"""

        async def fetch(self, query: str, *args: object) -> list[StubRecord]:
            if "rate_limit_buckets" in query:
                return [
                    StubRecord(
                        bucket_name="emails'); alert(1); ('",
                        kind="token_bucket",
                        state={},
                        updated_at=datetime(2026, 9, 27, 12, 0, tzinfo=UTC),
                    )
                ]
            return []

    client = _make_client(_ClockPool(_HostileConn(fetchrow=_job_row(_JOB_ID))))
    pages = [
        "/queues",
        "/queues/default",
        "/jobs",
        f"/jobs/{_JOB_ID}",
        "/history",
        "/workers",
        "/leader",
        "/actors",
        "/batches",
        f"/batches/{_BATCH_ID}",
        "/schedules",
        "/rate-limits",
        "/reservations",
    ]
    for page in pages:
        html = client.get(page).text
        handlers = re.findall(r"\son[a-z]+\s*=", html)
        assert not handlers, (
            f"{page} ships an inline event handler {handlers}: confirmations "
            "must ride the delegated-listener idiom (data attribute + submit "
            "listener), never an inline JS string"
        )


def test_job_detail_confirms_ride_data_not_inline_js(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The job detail page's cancel/retry confirms must carry the label as
    escaped DATA and confirm through the external chrome script's delegated
    submit listener - the idiom the rate-limits page was converted to."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = _make_client(_ClockPool(_ClockConn(fetchrow=_job_row(_JOB_ID))))
    html = client.get(f"/jobs/{_JOB_ID}").text
    assert 'data-confirm-label="Cancel job' in html, (
        "the cancel confirm's label must ride as a data attribute"
    )
    assert 'data-confirm-label="Retry job' not in html, "a running job renders no retry form"
    assert "/static/chrome.js" in html, (
        "the page must confirm through the external chrome script's delegated submit listener"
    )
    assert "addEventListener(" not in html, (
        "the confirm listener ships in /static/chrome.js, never inline: a strict host "
        "script-src 'self' blocks inline scripts"
    )

    terminal_job = _job_row(_JOB_ID)
    terminal_job["status"] = "failed"
    client = _make_client(_ClockPool(_ClockConn(fetchrow=terminal_job)))
    html = client.get(f"/jobs/{_JOB_ID}").text
    assert 'data-confirm-label="Retry job' in html, (
        "the retry confirm's label must ride as a data attribute"
    )


# ── 3. the tojson edges ───────────────────────────────────────────────────


_JOB_CONFIG_RE = re.compile(
    r'<script id="taskq-job-config" type="application/json">(.*?)</script>', re.S
)

_JOB_DETAIL_CONFIG_RE = re.compile(
    r'<script id="taskq-job-detail-config" type="application/json">(.*?)</script>', re.S
)


def _job_config(client: TestClient, **params: str) -> str:
    html = client.get("/jobs", params=params).text
    match = _JOB_CONFIG_RE.search(html)
    assert match is not None, "the jobs page must embed its config island"
    return match.group(1)


def _job_detail_config_island(html: str) -> str:
    """The raw JSON text of the job detail page's config island - the
    driver's single source for its URL prefix and poll cadence."""
    match = _JOB_DETAIL_CONFIG_RE.search(html)
    assert match is not None, "the job detail page must embed its config island"
    return match.group(1)


def test_jobs_config_island_carries_the_component_contract(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``admin.js`` reads this island as its only configuration, so every key
    here must have a live consumer and none may silently disappear: a lost
    ``sort``/``cursorAt`` snaps deep links back to page one, a lost
    ``allStatuses`` stops the Archived tab from scoping its combobox."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = _make_client(_ClockPool(_ClockConn()))
    assert set(json.loads(_job_config(client))) == {
        "tab",
        "basePath",
        "pollIntervalMs",
        "sort",
        "order",
        "cursorAt",
        "cursorId",
        "cursorDir",
        "liveOn",
        "selectedStatuses",
        "allStatuses",
        "totalRows",
        "totalCount",
        "totalCountCapped",
    }


def test_config_survives_a_script_breakout_payload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A text cursor carrying ``</script>`` must neither break out of the
    config island (tojson escapes it) nor lose a byte on the way to the
    machinery (parsed exactly as the browser parses the island)."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = _make_client(_ClockPool(_ClockConn()))
    payload = "</script><script>alert(1)</script>"
    config = _job_config(client, sort="actor", cursor_at=payload, cursor_id=_JOB_ID)
    assert "</script>" not in config, (
        "a raw </script> inside the config island ends the script element: "
        "the rest of the payload renders as markup"
    )
    assert json.loads(config)["cursorAt"] == payload


def test_config_round_trips_entity_shaped_values(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The double-encoding edge: a value that LOOKS like an entity (`&#39;`)
    and a value with a bare ampersand must reach the machinery verbatim -
    tojson inside autoescape must neither decode nor re-encode them."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = _make_client(_ClockPool(_ClockConn()))
    for raw in ("a&#39;b", "a&b", "a&#39;b&amp;c"):
        config = _job_config(client, sort="actor", cursor_at=raw, cursor_id=_JOB_ID)
        assert "&#39;" not in config.replace("\\u0026#39;", ""), (
            f"the entity-shaped value {raw!r} was re-encoded"
        )
        assert json.loads(config)["cursorAt"] == raw, raw


def test_job_detail_config_round_trips_an_ampersand_base_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The island's ``basePath`` must be the raw prefix, not the HTML-escaped
    one: an ``&`` in the deployed prefix used to reach realtime.js as
    ``&amp;`` and every URL it built 404ed, because entities never decode
    inside a script block. tojson is both the raw value and the script-safe
    encoding."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    base_path = "/taskq&env=prod"  # a prefix carrying an ampersand
    client = _make_client(_ClockPool(_ClockConn(fetchrow=_job_row(_JOB_ID))), base_path=base_path)
    island = _job_detail_config_island(client.get(f"/jobs/{_JOB_ID}").text)
    assert "&amp;" not in island, (
        "an HTML-escaped ampersand corrupts every URL realtime.js builds from the prefix"
    )
    assert json.loads(island)["basePath"] == base_path, (
        f"the island must carry the raw prefix, got {island!r}"
    )


# ── 4. the cap's uniformity ───────────────────────────────────────────────


def test_every_capped_surface_shares_one_cap() -> None:
    """The five capped read-only SQLs must share one limit value - a cap
    that drifted per page is a cap nobody can state in review."""
    from taskq.web.admin.ops import (
        _HELD_SLOTS_PAGE_SIZE,
        _RATE_LIMITS_PAGE_SIZE,
        _RESERVATIONS_PAGE_SIZE,
        _SCHEDULES_PAGE_SIZE,
    )
    from taskq.web.admin.workers import _WORKERS_PAGE_SIZE

    caps = {
        "_SCHEDULES_PAGE_SIZE": _SCHEDULES_PAGE_SIZE,
        "_RATE_LIMITS_PAGE_SIZE": _RATE_LIMITS_PAGE_SIZE,
        "_RESERVATIONS_PAGE_SIZE": _RESERVATIONS_PAGE_SIZE,
        "_HELD_SLOTS_PAGE_SIZE": _HELD_SLOTS_PAGE_SIZE,
        "_WORKERS_PAGE_SIZE": _WORKERS_PAGE_SIZE,
    }
    assert len(set(caps.values())) == 1, f"the read-only caps drifted: {caps}"


def test_every_capped_sql_limit_equals_its_constant() -> None:
    """The LIMIT in each SQL must BE its constant, not a literal that
    drifted away from the truncation arithmetic."""
    import re as _re

    from taskq.web.admin.ops import (
        _HELD_SLOTS_PAGE_SIZE,
        _HELD_SLOTS_SQL,
        _RATE_LIMITS_PAGE_SIZE,
        _RATE_LIMITS_SQL,
        _RESERVATIONS_PAGE_SIZE,
        _RESERVATIONS_SQL,
        _SCHEDULES_PAGE_SIZE,
        _SCHEDULES_SQL,
    )
    from taskq.web.admin.workers import _WORKERS_PAGE_SIZE, _WORKERS_SQL

    for name, sql, size in (
        ("_SCHEDULES_SQL", _SCHEDULES_SQL, _SCHEDULES_PAGE_SIZE),
        ("_RATE_LIMITS_SQL", _RATE_LIMITS_SQL, _RATE_LIMITS_PAGE_SIZE),
        ("_RESERVATIONS_SQL", _RESERVATIONS_SQL, _RESERVATIONS_PAGE_SIZE),
        ("_HELD_SLOTS_SQL", _HELD_SLOTS_SQL, _HELD_SLOTS_PAGE_SIZE),
        ("_WORKERS_SQL", _WORKERS_SQL, _WORKERS_PAGE_SIZE),
    ):
        match = _re.search(r"LIMIT (\d+)$", sql.strip())
        assert match is not None, f"{name} has no LIMIT"
        assert int(match.group(1)) == size, (
            f"{name}'s LIMIT ({match.group(1)}) drifted from its "
            f"truncation constant ({size}): the notice lies"
        )


def test_every_capped_page_announces_when_the_cap_bites(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every capped page says so when the cap bites (the render pins
    cover the schedules and held-slots notices only): workers, rate-limit
    buckets and reservation buckets get the same parametrized pin, plus
    the under-cap must not cry wolf."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    class _WorkersConn(_ClockConn):
        """fail-closed-exempt: the hostile-input suite's scripted worker rows"""

        def __init__(self, n: int) -> None:
            self._n = n

        async def fetch(self, query: str, *args: object) -> list[StubRecord]:
            if "FROM" in query and "workers" in query:
                return [
                    StubRecord(
                        hostname=f"w-{i}",
                        pid=i,
                        queues=["default"],
                        last_seen_at=datetime(2026, 9, 27, 12, 0, tzinfo=UTC),
                        is_leader=i == 0,
                        metadata=None,
                    )
                    for i in range(self._n)
                ]
            return []

    from taskq.web.admin.workers import _WORKERS_PAGE_SIZE

    client = _make_client(_ClockPool(_WorkersConn(_WORKERS_PAGE_SIZE)))
    html = client.get("/workers").text
    assert "Showing the" in html and str(_WORKERS_PAGE_SIZE) in html, (
        "a capped workers render must say the cap bit"
    )
    client = _make_client(_ClockPool(_WorkersConn(1)))
    assert "Showing the" not in client.get("/workers").text, (
        "an under-cap workers render must not cry wolf"
    )

    class _BucketsConn(_ClockConn):
        """fail-closed-exempt: the hostile-input suite's scripted bucket rows"""

        def __init__(self, n: int) -> None:
            self._n = n

        async def fetch(self, query: str, *args: object) -> list[StubRecord]:
            if "rate_limit_buckets" in query:
                return [
                    StubRecord(
                        bucket_name=f"b{i}",
                        kind="token_bucket",
                        state={},
                        updated_at=datetime(2026, 9, 27, 12, 0, tzinfo=UTC),
                    )
                    for i in range(self._n)
                ]
            return []

    from taskq.web.admin.ops import _RATE_LIMITS_PAGE_SIZE

    monkeypatch.setenv("TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET", "true")
    client = _make_client(_ClockPool(_BucketsConn(_RATE_LIMITS_PAGE_SIZE)))
    html = client.get("/rate-limits").text
    assert "Showing the" in html and str(_RATE_LIMITS_PAGE_SIZE) in html, (
        "a capped rate-limits render must say the cap bit"
    )
    client = _make_client(_ClockPool(_BucketsConn(1)))
    assert "Showing the" not in client.get("/rate-limits").text, (
        "an under-cap rate-limits render must not cry wolf"
    )

    class _ReservationsConn(_ClockConn):
        """fail-closed-exempt: the hostile-input suite's scripted reservation rows"""

        def __init__(self, n: int) -> None:
            self._n = n

        async def fetch(self, query: str, *args: object) -> list[StubRecord]:
            if "GROUP BY bucket_name" in query:
                return [
                    StubRecord(
                        bucket_name=f"b{i}",
                        held_count=0,
                        free_count=0,
                        total_slots=0,
                    )
                    for i in range(self._n)
                ]
            return []

    from taskq.web.admin.ops import _RESERVATIONS_PAGE_SIZE

    client = _make_client(_ClockPool(_ReservationsConn(_RESERVATIONS_PAGE_SIZE)))
    html = client.get("/reservations").text
    assert "Showing the" in html and str(_RESERVATIONS_PAGE_SIZE) in html, (
        "a capped reservations render must say the cap bit"
    )
    client = _make_client(_ClockPool(_ReservationsConn(1)))
    assert "Showing the" not in client.get("/reservations").text, (
        "an under-cap reservations render must not cry wolf"
    )


# ── 5. the offline pin ────────────────────────────────────────────────────


def test_every_page_loads_only_local_scripts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every <script src> on every page must resolve to the served
    /static dir. Alpine was moved off its CDN for the air-gapped ops
    deployment while lucide stayed on unpkg - that same deployment renders
    every data-lucide icon as an EMPTY <i>, the defect the icon boot was
    supposed to fix."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = _make_client(_ClockPool(_ClockConn(fetchrow=_job_row(_JOB_ID))))
    pages = [
        "/queues",
        "/queues/default",
        "/jobs",
        f"/jobs/{_JOB_ID}",
        "/history",
        "/workers",
        "/leader",
        "/actors",
        "/batches",
        f"/batches/{_BATCH_ID}",
        "/schedules",
        "/rate-limits",
        "/reservations",
    ]
    for page in pages:
        for src in re.findall(r'<script[^>]*\bsrc="([^"]+)"', client.get(page).text):
            assert not src.startswith(("http://", "https://")), (
                f"{page} loads {src} from the public internet - the "
                "air-gapped deployment loses the feature it carries"
            )
            assert src.startswith("/static/"), (
                f"{page} loads {src}: scripts must come from the served static dir"
            )


def test_prefix_walk_covers_every_url_bearing_attribute(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A prefix-deployment walk reading only src=/href= misses the forms
    (``action=``), the htmx navigation (``hx-get=``) and the SSE console
    (``sse-connect=``), which carry URLs too - a prefix-blind URL there
    breaks only when deployed, which is where the pin has to hold."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    external_prefix = "/taskq"
    base_path = f"{external_prefix}/admin"
    bundle = create_router(_ClockPool(_ClockConn()), base_path=base_path)  # pyright: ignore[reportArgumentType]
    app = FastAPI(root_path=external_prefix)
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    client = TestClient(app, root_path=external_prefix)

    pages = [
        "/taskq/admin/queues",
        "/taskq/admin/jobs",
        "/taskq/admin/history",
        "/taskq/admin/actors",
        "/taskq/admin/rate-limits",
        "/taskq/admin/schedules",
    ]
    url_attrs = re.compile(r'(?:\bsrc|\bhref|\baction|\bhx-get|\bhx-post|\bsse-connect)="([^"]+)"')
    checked = 0
    for page in pages:
        response = client.get(page)
        assert response.status_code == 200, page
        for url in url_attrs.findall(response.text):
            if url.startswith(("http://", "https://")):
                continue
            # every local URL must be absolute from the root (a relative
            # "static/x" resolves against the page URL, which differs per
            # route - the ./static edge that passes a unit test and breaks
            # a deployment)
            assert url.startswith("/"), (
                f"{page} emits the relative URL {url!r}: relative URLs "
                "resolve against the page's own path, not the prefix"
            )
            assert url.startswith((base_path, external_prefix)), (
                f"{page} emits {url!r} without the external prefix"
            )
            checked += 1
    assert checked > 0, "the walk must have collected URL-bearing attributes"


# ── 6. this suite's own hardening: the cells its earlier pins left unpinned ─
#
# Pins over the gaps the earlier pins left: the job detail config's base
# path was pinned for the ampersand prefix only (the ``</script>``
# break-out and the empty root-deployment prefix were not), and the
# vendored lucide file had no integrity pin at all - a silently corrupted
# vendor is the air-gap failure the local-only move was made to prevent,
# discovered only when the icons never render.

_LUCIDE_UNPKG_SHA256 = (
    # The hash of the bytes https://unpkg.com/lucide@0.544.0/dist/umd/lucide.min.js
    # served at the time of vendoring (verified by fetch + compare). unpkg
    # serves immutable versioned URLs, so a mismatch here means the vendored
    # copy was corrupted or silently re-vendored from something else - the
    # icons break offline either way, and the pin forces a conscious update.
    "72646e574ecc776f056949d914e5f461881e639b236910680e38b097d3561634"
)

_ALPINE_CSP_UNPKG_SHA256 = (
    # The hash of https://unpkg.com/@alpinejs/csp@3.14.9/dist/cdn.min.js,
    # verified by fetch + compare when vendored. The pin holds the CSP
    # variant specifically: the standard 3.14.9 build is within a kilobyte of
    # the same size and carries the same version string, but compiles its
    # expressions with `new AsyncFunction`, which a strict host script-src
    # 'self' (no 'unsafe-eval') makes throw on every directive - the combobox
    # and the live jobs machinery simply stop, and nothing else in the page
    # reports why. Newer Alpine 3.17.x security fixes for attribute binding
    # (`x-bind="object"`) and the newer CSP expression parser do not apply to
    # 3.14.9's dot-path-only evaluator or TaskQ's templates (neither
    # `x-bind="object"` nor `x-html` is used); version bumps happen in a
    # dedicated dependency refresh.
    "820bc9503874024057da244dc30c21301548329eb9a00e7937e91c4d3908b273"
)
_ALPINE_CSP_UNPKG_BYTES = 45328


def test_job_detail_config_survives_a_script_breakout_base_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A prefix carrying ``</script>`` must not break out of the config
    island: tojson escapes it, so the rest of the payload parses back as
    the base path instead of rendering as markup."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    payload = '</script><script>alert(\'"breakout")</script>'
    client = _make_client(_ClockPool(_ClockConn(fetchrow=_job_row(_JOB_ID))), base_path=payload)
    island = _job_detail_config_island(client.get(f"/jobs/{_JOB_ID}").text)
    assert "</script>" not in island, (
        "a raw </script> inside the config island ends the script element: "
        "the rest of the prefix renders as markup"
    )
    assert json.loads(island)["basePath"] == payload, (
        f"the island must round-trip the raw prefix, got {island!r}"
    )


def test_job_detail_config_empty_prefix_is_a_valid_root_deployment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A root deployment (no prefix) renders an empty ``basePath`` string -
    the driver prefixes every URL it builds with it, so an empty string is
    the root mount and must not arrive as null or a missing key."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS", "5.0")
    client = _make_client(_ClockPool(_ClockConn(fetchrow=_job_row(_JOB_ID))), base_path="")
    html = client.get(f"/jobs/{_JOB_ID}").text
    config = json.loads(_job_detail_config_island(html))
    assert config == {"basePath": "", "pollIntervalMs": 5000}, (
        f"the root deployment's island must carry the empty prefix and the cadence, got {config!r}"
    )
    for src in re.findall(r'<script[^>]*\bsrc="([^"]+)"', html):
        assert src.startswith("/static/"), (
            f"the root deployment's script src {src!r} must be root-absolute"
        )


def test_vendored_lucide_is_the_pinned_unpkg_build() -> None:
    """The vendored lucide.min.js must be byte-identical to the pinned unpkg
    v0.544.0 UMD build and carry lucide's ISC license header. A silently
    corrupted vendor renders every icon as an empty ``<i>`` offline; the hash
    pin makes that a red test instead of a discovery."""
    vendored = (
        Path(__file__).resolve().parents[2] / "src" / "taskq" / "web" / "static" / "lucide.min.js"
    )
    assert vendored.exists(), "the vendored lucide asset must ship in the static dir"
    body = vendored.read_bytes()
    assert hashlib.sha256(body).hexdigest() == _LUCIDE_UNPKG_SHA256, (
        "lucide.min.js's bytes drifted from the pinned unpkg v0.544.0 UMD "
        "build - re-vendor consciously and update the pin, or restore the "
        "exact file (a corrupted vendor breaks the icons offline)"
    )
    header = body[:512].decode("utf-8", errors="replace")
    assert "@license lucide v0.544.0 - ISC" in header, (
        "the vendored lucide must carry its ISC license header with the "
        "pinned version (the repo's vendoring discipline)"
    )


def test_vendored_alpine_is_the_pinned_csp_build() -> None:
    """The vendored alpine.min.js must be byte-identical to
    ``@alpinejs/csp@3.14.9``'s CDN build - the variant whose evaluator
    resolves dot paths instead of compiling strings. A drifted file here is
    silently the standard build again, and under a strict host script-src
    'self' every Alpine directive on the jobs page throws: the whole live
    machinery and the status combobox go inert with no visible cause.

    Held intentionally at 3.14.9: newer 3.17.x evaluator-parser security fixes
    target a newer parser generation absent from 3.14.9 and ``x-bind="object"``
    / ``x-html`` forms TaskQ templates do not use. Future upgrades belong to a
    dedicated dependency refresh."""
    vendored = (
        Path(__file__).resolve().parents[2] / "src" / "taskq" / "web" / "static" / "alpine.min.js"
    )
    assert vendored.exists(), "the vendored Alpine asset must ship in the static dir"
    body = vendored.read_bytes()
    assert len(body) == _ALPINE_CSP_UNPKG_BYTES, (
        f"alpine.min.js is {len(body)} bytes, not the pinned "
        f"{_ALPINE_CSP_UNPKG_BYTES} of @alpinejs/csp@3.14.9"
    )
    assert hashlib.sha256(body).hexdigest() == _ALPINE_CSP_UNPKG_SHA256, (
        "alpine.min.js's bytes drifted from the pinned @alpinejs/csp 3.14.9 "
        "build - re-vendor consciously and update the pin, or restore the "
        "exact file (the standard build needs 'unsafe-eval' and breaks under "
        "a strict host policy)"
    )
    assert b'version:"3.14.9"' in body, "the vendored Alpine must carry the version the pin holds"
