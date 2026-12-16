"""Tests for jobs page routes and template in taskq.web.admin."""

import json
import re
from collections.abc import Callable
from typing import Any

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from taskq.web.admin import create_router

from . import ServedPage, _StubPool

# ── Route discovery ────────────────────────────────────────────────────


pytestmark = [pytest.mark.fastapi]


def test_jobs_routes_registered_via_discovery(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """GET /jobs and GET /jobs/count routes are present after create_router."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)
    route_paths = [getattr(r, "path", None) for r in bundle.router.routes]
    assert "/jobs" in route_paths
    assert "/jobs/count" in route_paths


# ── GET /jobs ───────────────────────────────────────────────────────────


def test_jobs_returns_html(monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]) -> None:
    """GET /jobs returns 200 with text/html content type."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/jobs")
    assert response.status_code == 200
    ct = response.headers.get("content-type", "")
    assert "text/html" in ct


def test_jobs_live_tab_returns_html(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """GET /jobs?tab=live returns 200."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/jobs?tab=live")
    assert response.status_code == 200
    assert "text/html" in response.headers.get("content-type", "")


def test_jobs_archived_tab_returns_html(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """GET /jobs?tab=archived returns 200."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/jobs?tab=archived")
    assert response.status_code == 200
    assert "text/html" in response.headers.get("content-type", "")


def test_jobs_status_filter_succeeded(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """GET /jobs?status=succeeded returns 200."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/jobs?status=succeeded")
    assert response.status_code == 200


def test_jobs_multiple_status_filters(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """Multiple status= params are accepted and return 200."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/jobs?status=succeeded&status=failed")
    assert response.status_code == 200


def test_jobs_invalid_status_returns_400(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """Invalid ?status= value returns HTTP 400."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/jobs?status=bogus_status")
    assert response.status_code == 400


def test_jobs_actor_and_queue_filters(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """actor= and queue= filter params are accepted and return 200."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/jobs?actor=send_email&queue=default")
    assert response.status_code == 200


def test_jobs_identity_and_fairness_filters(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """identity_key= and fairness_key= filter params are accepted."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/jobs?identity_key=idem-123&fairness_key=fair-456")
    assert response.status_code == 200


def test_jobs_search_filter(monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]) -> None:
    """search= param is accepted."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/jobs?search=test")
    assert response.status_code == 200


def test_jobs_time_range_filter(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """time_range= param is accepted."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/jobs?time_range=24h")
    assert response.status_code == 200


def test_jobs_invalid_tab_returns_400(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """Unknown tab value fails closed with HTTP 400."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/jobs?tab=bogus")
    assert response.status_code == 400


# ── GET /jobs/count ─────────────────────────────────────────────────────


def test_jobs_count_returns_json(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """GET /jobs/count returns 200 with application/json."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/jobs/count")
    assert response.status_code == 200
    body = response.json()
    assert "count" in body
    assert isinstance(body["count"], int)


# ── Template structure ─────────────────────────────────────────────────


def test_jobs_template_extends_base(monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool) -> None:
    """jobs.html extends _base.html."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)
    env = bundle.templates
    assert env.loader is not None
    source = env.loader.get_source(env, "jobs.html")[0]
    assert 'extends "_base.html"' in source


def test_jobs_template_renders_empty_state(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """jobs.html renders empty-state message when jobs list is empty."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)
    env = bundle.templates
    template = env.get_template("jobs.html")
    html = template.render(
        jobs=[],
        tab="live",
        statuses=["succeeded", "failed"],
        all_statuses=["abandoned", "cancelled", "crashed", "failed", "succeeded"],
        active_statuses=["pending", "scheduled", "running"],
        terminal_statuses=["abandoned", "cancelled", "crashed", "failed", "succeeded"],
        actor_filter="",
        queue_filter="",
        time_range="",
        time_from="",
        time_to="",
        identity_key="",
        fairness_key="",
        search="",
        sort="",
        order="desc",
        current_cursor_at=None,
        current_cursor_id=None,
        current_cursor_dir=None,
        live="on",
        has_next=False,
        next_cursor_at="",
        next_cursor_id="",
        prev_cursor_at="",
        prev_cursor_id="",
        cursor_dir="next",
        total_rows=0,
        total_count=0,
        total_count_capped=False,
        total_display="0",
        realtime_mode="polling",
        mode_label="polling mode",
        suppress_refresh=True,
    )
    assert "No jobs found" in html
    assert "Next" not in html or "Next page" not in html


def test_jobs_template_renders_pagination_link(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """jobs.html renders next-page link when has_next is True."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)
    env = bundle.templates
    template = env.get_template("jobs.html")
    html = template.render(
        jobs=[
            {
                "id": "abc-123",
                "actor": "send_email",
                "queue": "default",
                "status": "succeeded",
                "finished_at": "2025-01-01T12:00:00",
                "created_at": "2025-01-01T12:00:00",
                "scheduled_at": "2025-01-01T12:00:00",
                "started_at": "2025-01-01T12:00:00",
                "attempt": 1,
                "max_attempts": 3,
                "duration_ms": 1000,
                "priority": 5,
                "identity_key": None,
                "fairness_key": None,
                "progress_state": None,
                "error_message": None,
            }
        ],
        tab="live",
        statuses=["succeeded"],
        all_statuses=["abandoned", "cancelled", "crashed", "failed", "succeeded"],
        active_statuses=["pending", "scheduled", "running"],
        terminal_statuses=["abandoned", "cancelled", "crashed", "failed", "succeeded"],
        actor_filter="",
        queue_filter="",
        time_range="",
        time_from="",
        time_to="",
        identity_key="",
        fairness_key="",
        search="",
        sort="",
        order="desc",
        current_cursor_at=None,
        current_cursor_id=None,
        current_cursor_dir=None,
        live="on",
        has_next=True,
        next_cursor_at="2025-01-01T11:00:00",
        next_cursor_id="00000000-0000-0000-0000-000000000001",
        prev_cursor_at="",
        prev_cursor_id="",
        cursor_dir="next",
        total_rows=1,
        total_count=1,
        total_count_capped=False,
        total_display="1",
        realtime_mode="polling",
        mode_label="polling mode",
        suppress_refresh=True,
    )
    assert "Next" in html


def test_jobs_table_partial_renders_rows(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """_partials/job_table.html renders job rows with status badges."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)
    env = bundle.templates
    template = env.get_template("_partials/job_table.html")
    html = template.render(
        jobs=[
            {
                "id": "abc-123",
                "actor": "send_email",
                "queue": "default",
                "status": "succeeded",
                "finished_at": "2025-01-01T12:00:00",
                "created_at": "2025-01-01T12:00:00",
                "scheduled_at": "2025-01-01T12:00:00",
                "started_at": "2025-01-01T12:00:00",
                "attempt": 1,
                "max_attempts": 3,
                "duration_ms": 1200,
                "priority": 5,
                "identity_key": None,
                "fairness_key": None,
                "progress_state": None,
                "error_message": None,
            },
            {
                "id": "def-456",
                "actor": "send_email",
                "queue": "default",
                "status": "failed",
                "finished_at": "2025-01-01T11:00:00",
                "created_at": "2025-01-01T11:00:00",
                "scheduled_at": "2025-01-01T11:00:00",
                "started_at": "2025-01-01T11:00:00",
                "attempt": 3,
                "max_attempts": 3,
                "duration_ms": None,
                "priority": 5,
                "identity_key": None,
                "fairness_key": None,
                "progress_state": None,
                "error_message": "Something broke",
            },
        ],
        tab="live",
        statuses=["succeeded", "failed"],
        all_statuses=["abandoned", "cancelled", "crashed", "failed", "succeeded"],
        active_statuses=["pending", "scheduled", "running"],
        terminal_statuses=["abandoned", "cancelled", "crashed", "failed", "succeeded"],
        actor_filter="",
        queue_filter="",
        time_range="",
        time_from="",
        time_to="",
        identity_key="",
        fairness_key="",
        search="",
        live="on",
        has_next=False,
        next_cursor_at="",
        next_cursor_id="",
        prev_cursor_at="",
        prev_cursor_id="",
        cursor_dir="next",
        total_rows=2,
        realtime_mode="polling",
        mode_label="polling mode",
        suppress_refresh=True,
    )
    assert "send_email" in html
    assert "succeeded" in html.lower()
    assert "failed" in html.lower()


# ── Nav link in base template ──────────────────────────────────────────


def test_base_template_contains_jobs_nav_link(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """_base.html nav includes a link to /jobs."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)
    env = bundle.templates
    assert env.loader is not None
    source = env.loader.get_source(env, "_base.html")[0]
    assert "/jobs" in source


# ── The status filter ────────────────────────────────────────────────────


def test_jobs_page_renders_the_shared_status_combobox(
    make_app: Callable[..., Any],
) -> None:
    """The jobs filter renders the same strict-CSP combobox macro /history uses.

    Its options and starting selection come from the page's own #taskq-job-config
    island (which the jobs machinery also parses), never the shared
    status-combobox island: one page, one config source. The submitted statuses
    are the hidden inputs bound to the selection, so the dropdown's checkboxes
    carry no name="status" of their own.
    """
    response = make_app().get("/jobs")
    assert response.status_code == 200, response.text[:400]
    html = response.text
    page = ServedPage()
    page.feed(html)
    page.close()

    assert 'x-data="statusCombobox"' in html
    assert '@keydown.escape="closeOnEscape"' in html
    assert "taskq-job-config" in page.islands
    assert "taskq-status-combobox-config" not in page.islands

    config = json.loads(page.island("taskq-job-config"))
    assert config["allStatuses"], "the combobox is configured from the page's island"
    assert isinstance(config["selectedStatuses"], list)

    status_inputs = re.findall(r'<input[^>]*\bname="status"[^>]*>', html)
    assert status_inputs, "the combobox must submit the operator's selection"
    for tag in status_inputs:
        assert 'type="hidden"' in tag, tag
    status_selects = re.findall(r'<select[^>]*\bname="status"[^>]*>', html)
    assert len(status_selects) == 1, status_selects
    assert 'id="job-filter-status"' in status_selects[0], status_selects[0]


def test_archived_jobs_native_filter_submission_preserves_tab_and_live_state(
    make_app: Callable[..., Any],
) -> None:
    """Without Alpine, the native status select still submits the other form state.

    The tab and live-toggle inputs need server-rendered values as well as their
    enhanced bindings; otherwise filtering an archived, paused page silently
    returns the operator to the live tab.
    """
    client = make_app()
    response = client.get("/jobs?tab=archived&live=off&status=failed")
    assert response.status_code == 200, response.text[:400]

    controls: dict[str, str] = {}
    for name in ("tab", "live"):
        control = re.search(
            rf'<input\b(?=[^>]*\btype="hidden")(?=[^>]*\bname="{name}")[^>]*>',
            response.text,
        )
        assert control is not None, f"the jobs form must carry {name}"
        value = re.search(r'(?:^|\s)value="([^"]*)"', control.group(0))
        assert value is not None, f"{name} needs a value before Alpine boots"
        controls[name] = value.group(1)
    controls["status"] = "failed"

    submitted = client.get("/jobs", params=controls)
    assert submitted.status_code == 200, submitted.text[:400]
    page = ServedPage()
    page.feed(submitted.text)
    page.close()
    config = json.loads(page.island("taskq-job-config"))
    assert config["tab"] == "archived"
    assert config["liveOn"] is False
    assert config["selectedStatuses"] == ["failed"]


def test_archived_jobs_page_confines_the_combobox_to_terminal_statuses(
    make_app: Callable[..., Any],
) -> None:
    """The Archived tab offers only the terminal statuses, in the enhanced list
    and the no-JS fallback alike: a live status there is an impossible filter."""
    response = make_app().get("/jobs?tab=archived")
    assert response.status_code == 200, response.text[:400]
    html = response.text
    page = ServedPage()
    page.feed(html)
    page.close()

    terminal = ["abandoned", "cancelled", "crashed", "failed", "succeeded"]
    assert json.loads(page.island("taskq-job-config"))["allStatuses"] == terminal
    select = re.search(
        r'<select id="job-filter-status" name="status" multiple.*?</select>', html, re.S
    )
    assert select is not None
    assert re.findall(r'<option value="([a-z]+)"', select.group(0)) == terminal
