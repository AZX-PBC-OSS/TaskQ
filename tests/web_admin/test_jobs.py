"""Tests for job detail routes, templates, traceback truncation, and XSS prevention."""

# ruff: noqa: S608  # Why: every schema interpolation is a fixture-derived test
# identifier, and every value is $-bound (the tests/web_admin/test_batch_detail_pg.py
# header's own rule for the real-PG seeding this file carries).

import json
import re
import uuid
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from html.parser import HTMLParser
from typing import Any
from urllib.parse import urlencode

import asyncpg
import httpx
import pytest
import structlog.testing

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from fastapi import FastAPI  # Why: importorskip guard must precede.

from taskq._ids import new_uuid
from taskq.testing.fixtures import ModulePgSchema
from taskq.web.admin import create_router, setup_admin_state
from taskq.web.admin import jobs as jobs_module
from taskq.web.admin._constants import (
    _PAGE_SIZE,  # pyright: ignore[reportPrivateUsage]  # Why: the seed is one page over the production page size, so the page turn is exercised rather than asserted twice.
)
from taskq.web.admin.jobs import _FILTER_PARAMS, _normalize_row, _truncate_traceback

from . import ServedPage, StubConnection, StubRecord, _StubPool
from ._fixtures import admin_app, admin_client, count_granted_access_exclusive_locks

#: The marker, with its optional own-line separator. The separator counts
#: toward the marker's width, so it is matched with the marker.
_MARKER = re.compile(r"\n?\.\.\. \((\d+) more characters\)")

#: The two shipped bounds whose markers this file pins.
_REASON_LIMIT = 500
_DISPLAY_LIMIT = 2000


def _assert_marker_reports_the_cut(name: str, bounded: str, total: int) -> None:
    """The marker's count must equal the characters the bound actually dropped."""
    marker = _MARKER.search(bounded)
    assert marker is not None, f"{name}: no marker on an over-cap value: {bounded[-40:]!r}"
    kept = bounded[: marker.start()]
    assert int(marker.group(1)) == total - len(kept), (
        f"{name}: the marker claims {marker.group(1)} dropped while the bound kept "
        f"{len(kept)} of {total} characters"
    )


# ── Job detail route: discovery and registration ───────────────────────


pytestmark = [pytest.mark.fastapi]


def test_job_detail_route_registered_via_discovery(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """GET /jobs/{job_id} route is present after create_router."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    route_paths = [getattr(r, "path", None) for r in bundle.router.routes]  # pyright: ignore[reportUnknownVariableType]  # Why: APIRouter.routes is not fully typed.
    assert "/jobs/{job_id}" in route_paths  # pyright: ignore[reportUnknownVariableType]


def test_job_detail_not_found_returns_404(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """Job not found returns HTTP 404."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/jobs/00000000-0000-0000-0000-000000000000")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 404  # pyright: ignore[reportUnknownVariableType]


def test_job_detail_invalid_uuid_returns_422(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """Invalid UUID in path returns HTTP 422 (FastAPI default validation)."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/jobs/not-a-uuid")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 422  # pyright: ignore[reportUnknownVariableType]


# ── Job detail template ────────────────────────────────────────────────


def _detail_job_data(**overrides: object) -> dict[str, object]:
    """The minimal job mapping job_detail.html renders, with per-test overrides."""
    data: dict[str, object] = {
        "id": "00000000-0000-0000-0000-000000000010",
        "actor": "sync_data",
        "queue": "default",
        "status": "running",
        "priority": 0,
        "attempt": 168,
        "max_attempts": 3,
        "retry_kind": "indefinite",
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
    data.update(overrides)
    return data


def test_job_detail_marks_max_attempts_inert_for_indefinite_retry(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """An indefinite-kind job ignores max_attempts entirely (retries.md §2):
    the stored ceiling is inert, so the Attempt cell must not advertise it
    as a live budget - a row can legitimately sit at attempt 168 over a
    stored 3, and "168 / 3" reads as a lie about what is enforced."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    template = bundle.templates.get_template("job_detail.html")

    html = template.render(job=_detail_job_data(), attempts=[], events=[])

    assert "168 / — (indefinite)" in html, (
        "the inert ceiling must render as — (indefinite), keeping the real attempt count visible"
    )
    assert "168 / 3" not in html, (
        "rendering the stored max_attempts as-is advertises a budget the job is not enforcing"
    )


def test_job_detail_renders_the_ceiling_for_bounded_kinds(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """The control: a bounded retry_kind renders the real ceiling."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    template = bundle.templates.get_template("job_detail.html")

    html = template.render(
        job=_detail_job_data(retry_kind="transient", attempt=2), attempts=[], events=[]
    )

    assert "2 / 3" in html
    assert "— (indefinite)" not in html


#: A run id the workflow panels name; the pages render it as text when the
#: workflow surface is off and as a link when it is on.
_WORKFLOW_RUN_ID = "0198e2a7-9c1b-7c6a-b2f5-3f4a5b6c7d8e"


@pytest.mark.parametrize(
    ("job_overrides", "panel", "cli_command", "generic_verb"),
    [
        pytest.param(
            {"status": "running", "step_key": "charge"},
            {"workflow_cancel_required": True, "workflow_retry_required": False},
            f"taskq flows cancel {_WORKFLOW_RUN_ID}",
            "cancel",
            id="cancel-panel",
        ),
        pytest.param(
            {"status": "failed", "step_key": "charge"},
            {"workflow_cancel_required": False, "workflow_retry_required": True},
            f"taskq flows retry {_WORKFLOW_RUN_ID} charge",
            "retry",
            id="retry-panel",
        ),
    ],
)
def test_job_detail_workflow_panel_keeps_cli_guidance_without_dead_links(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
    job_overrides: dict[str, object],
    panel: dict[str, bool],
    cli_command: str,
    generic_verb: str,
) -> None:
    """A workflows-disabled mount registers no /workflows page and no /api/runs
    action, so a workflow row's panel names the run id and the CLI door (both
    true) without linking to either dead path. The row is still routed away
    from the generic verb's form, because that POST is refused either way."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool, enable_workflows=False)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    template = bundle.templates.get_template("job_detail.html")
    job = _detail_job_data(**job_overrides)

    html = template.render(
        job=job,
        attempts=[],
        events=[],
        terminal_statuses={"succeeded", "failed", "cancelled"},
        is_archived=False,
        csrf_token="csrf-token",
        admin_actions_enabled=True,
        backend_configured=True,
        workflow_run_id=_WORKFLOW_RUN_ID,
        realtime_mode="polling",
        mode_label="polling mode",
        **panel,
    )

    assert _WORKFLOW_RUN_ID in html, "the run the row belongs to is still named"
    assert cli_command in html, "the CLI door is still offered"
    assert f"/workflows/{_WORKFLOW_RUN_ID}" not in html
    assert "/api/runs/" not in html
    assert f'action="/jobs/{job["id"]}/{generic_verb}"' not in html, (
        "a workflow row must not offer the generic verb its backend refuses"
    )


def test_jobs_list_marks_max_attempts_inert_for_indefinite_retry(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """The jobs list's Attempt column carries the same marker (the row is
    where an operator scanning a queue first meets the inert field)."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    html = _render_job_table(
        stub_pool,
        jobs=[_render_job_table_row(retry_kind="indefinite", attempt=168)],
    )
    assert "168 / — (indefinite)" in html
    assert "168/3" not in html

    html = _render_job_table(
        stub_pool,
        jobs=[_render_job_table_row(retry_kind="transient", attempt=2)],
    )
    assert "2 / 3" in html
    assert "— (indefinite)" not in html


def test_jobs_list_queries_fetch_retry_kind() -> None:
    """The marker needs retry_kind selected: a column the query never
    fetches can never be rendered (the lease-column pin's shape)."""
    from taskq.web.admin.jobs import _ARCHIVE_COLS, _LIVE_COLS

    for name, cols in (("_LIVE_COLS", _LIVE_COLS), ("_ARCHIVE_COLS", _ARCHIVE_COLS)):
        assert "retry_kind" in cols.lower(), (
            f"{name} must select retry_kind so the Attempt cell can mark an "
            "indefinite row's ceiling inert"
        )


def test_job_detail_template_extends_base(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """DoD: job_detail.html extends _base.html."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    source = env.loader.get_source(env, "job_detail.html")[0]  # pyright: ignore[reportOptionalMemberAccess, reportUnknownMemberType]  # Why: loader is set by create_router.
    assert 'extends "_base.html"' in source


def test_job_detail_template_uses_job_card_partial(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """DoD: job_detail.html imports job_card from _partials/job_card.html."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    source = env.loader.get_source(env, "job_detail.html")[0]  # pyright: ignore[reportOptionalMemberAccess, reportUnknownMemberType]  # Why: loader is set by create_router.
    assert 'from "_partials/job_card.html" import status_badge' in source


def test_job_detail_template_renders_all_job_columns(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """job_detail.html renders all required job columns."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("job_detail.html")
    job_data: dict[str, object] = {
        "id": "00000000-0000-0000-0000-000000000001",
        "actor": "send_email",
        "queue": "default",
        "status": "running",
        "priority": 0,
        "attempt": 1,
        "max_attempts": 3,
        "scheduled_at": "2025-01-01T00:00:00+00:00",
        "started_at": "2025-01-01T00:00:01+00:00",
        "finished_at": None,
        "error_class": None,
        "error_message": None,
        "error_traceback": None,
        "trace_id": "abc123",
        "payload": '{"to": "user@example.com"}',
        "metadata": '{"source": "api"}',
    }
    html = template.render(job=job_data, attempts=[], events=[])
    assert "send_email" in html
    assert "default" in html
    assert "running" in html
    assert "abc123" in html
    assert "user@example.com" in html


def test_job_detail_template_renders_attempt_history(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """job_detail.html renders attempt history with error fields."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("job_detail.html")
    job_data: dict[str, object] = {
        "id": "00000000-0000-0000-0000-000000000002",
        "actor": "process_order",
        "queue": "orders",
        "status": "failed",
        "priority": 0,
        "attempt": 2,
        "max_attempts": 3,
        "scheduled_at": "2025-01-01T00:00:00+00:00",
        "started_at": None,
        "finished_at": "2025-01-01T00:01:00+00:00",
        "error_class": "ValueError",
        "error_message": "invalid input",
        "error_traceback": "Traceback...",
        "trace_id": None,
        "payload": "{}",
        "metadata": "{}",
    }
    attempts_data: list[dict[str, object]] = [
        {
            "attempt": 1,
            "started_at": "2025-01-01T00:00:01+00:00",
            "finished_at": "2025-01-01T00:00:10+00:00",
            "outcome": "failed",
            "duration_ms": 9000,
            "worker_id": "00000000-0000-0000-0000-000000000099",
            "error_class": "TimeoutError",
            "error_message": "deadline exceeded",
            "error_traceback": "Traceback (most recent call last):\nTimeoutError",
        },
        {
            "attempt": 2,
            "started_at": "2025-01-01T00:00:20+00:00",
            "finished_at": "2025-01-01T00:00:25+00:00",
            "outcome": "failed",
            "duration_ms": 5000,
            "worker_id": "00000000-0000-0000-0000-000000000098",
            "error_class": "ValueError",
            "error_message": "invalid input",
            "error_traceback": None,
        },
    ]
    html = template.render(job=job_data, attempts=attempts_data, events=[])
    assert "TimeoutError" in html
    assert "deadline exceeded" in html
    assert "9.0s" in html
    assert "ValueError" in html
    assert "invalid input" in html
    assert "Attempt History" in html


def test_job_detail_template_renders_event_log(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """job_detail.html renders event log from job_events."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("job_detail.html")
    job_data: dict[str, object] = {
        "id": "00000000-0000-0000-0000-000000000003",
        "actor": "send_email",
        "queue": "default",
        "status": "succeeded",
        "priority": 0,
        "attempt": 1,
        "max_attempts": 3,
        "scheduled_at": "2025-01-01T00:00:00+00:00",
        "started_at": None,
        "finished_at": None,
        "error_class": None,
        "error_message": None,
        "error_traceback": None,
        "trace_id": None,
        "payload": "{}",
        "metadata": "{}",
    }
    events_data: list[dict[str, object]] = [
        {
            "occurred_at": "2025-01-01T00:00:00+00:00",
            "kind": "state_change",
            "detail": '{"from": "pending", "to": "running"}',
        },
        {
            "occurred_at": "2025-01-01T00:00:05+00:00",
            "kind": "state_change",
            "detail": '{"from": "running", "to": "succeeded"}',
        },
    ]
    html = template.render(job=job_data, attempts=[], events=events_data)
    assert "Event Log" in html
    assert "state_change" in html


def test_job_detail_template_empty_events_not_error(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """Empty event log renders 'No events recorded' (not an error)."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("job_detail.html")
    html = template.render(
        job={
            "id": "1",
            "actor": "a",
            "queue": "q",
            "status": "pending",
            "priority": 0,
            "attempt": 0,
            "max_attempts": 3,
            "scheduled_at": "",
            "started_at": None,
            "finished_at": None,
            "error_class": None,
            "error_message": None,
            "error_traceback": None,
            "trace_id": None,
            "payload": "{}",
            "metadata": "{}",
        },
        attempts=[],
        events=[],
    )
    assert "No events recorded" in html


# ── Traceback truncation ─────────────────────────────────────────


def test_truncate_traceback_short() -> None:
    """Short traceback is not truncated."""
    assert _truncate_traceback("short error") == "short error"


def test_truncate_traceback_none() -> None:
    """None traceback stays None."""
    assert _truncate_traceback(None) is None


def test_truncate_traceback_long() -> None:
    """Traceback over the display bound is cut, and the marker names the cut."""
    long_tb = "x" * 2500
    result = _truncate_traceback(long_tb)
    assert result is not None
    assert len(result) <= 2000
    _assert_marker_reports_the_cut("job traceback", result, len(long_tb))


def test_truncate_traceback_exactly_2000() -> None:
    """Traceback exactly 2000 chars is not truncated."""
    tb_2000 = "x" * 2000
    result = _truncate_traceback(tb_2000)
    assert result == tb_2000


def test_truncate_traceback_2001() -> None:
    """A 2001-char traceback is bounded to 2000 and the marker names the
    characters the cut actually dropped.

    Keeping ``limit - len(marker)`` characters drops the marker's own width
    on top of the ``len - limit`` the naive count reports, so the marker used
    to claim ``1 more characters`` while hiding 25. The marker is the reader's
    only signal that the traceback is not the whole one, so its count must be
    the cut, not an estimate of it.
    """
    tb_2001 = "x" * 2001
    result = _truncate_traceback(tb_2001)
    assert result is not None
    assert len(result) == 2000
    _assert_marker_reports_the_cut("job traceback", result, len(tb_2001))


def test_the_truncation_marker_reports_the_exact_dropped_count_everywhere() -> None:
    """All bounds that carry the ``... (N more characters)`` marker report the
    text they actually dropped, at every decimal-width rollover.

    The audit reason bound and the two display bounds (a job's traceback and a
    workflow node's error text) had each grown their own copy of the naive
    arithmetic, so all four under-reported by the marker's own width: a
    2500-char traceback claimed 500 characters were missing while 526 were.
    One leaf now solves the cut and the marker's width together; this pin holds
    every consumer to it, at the lengths where a one-shot ``len - limit``
    correction lands off by one (a two-digit count widening to three).
    """
    from taskq._text import truncate_with_dropped_count
    from taskq.audit import bound_reason
    from taskq.web.admin._wf_rows import _truncate_error_text

    def _shared(text: str) -> str:
        return truncate_with_dropped_count(text, _REASON_LIMIT)

    def _reason(text: str) -> str:
        return bound_reason(text, _REASON_LIMIT) or ""

    def _node_text(text: str) -> str:
        return _truncate_error_text(text) or ""

    def _traceback(text: str) -> str:
        return _truncate_traceback(text) or ""

    for name, bound, build in (
        ("shared leaf", _REASON_LIMIT, _shared),
        ("audit reason", _REASON_LIMIT, _reason),
        ("job traceback", _DISPLAY_LIMIT, _traceback),
        ("node error text", _DISPLAY_LIMIT, _node_text),
    ):
        for total in (bound + 1, bound + 25, bound + 100, bound * 6):
            bounded = build("z" * total)
            assert len(bounded) <= bound, (
                f"{name}: the {bound}-character bound overshot: {len(bounded)}"
            )
            _assert_marker_reports_the_cut(name, bounded, total)


# ── XSS prevention: autoescape on job detail fields ──────────────────────


def test_job_detail_autoescapes_payload_and_error_fields(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """Job detail page auto-escapes user-derived fields (no raw <script>)."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("job_detail.html")
    xss_payload = '<script>alert("xss")</script>'
    html = template.render(
        job={
            "id": "00000000-0000-0000-0000-000000000004",
            "actor": "test",
            "queue": "default",
            "status": "failed",
            "priority": 0,
            "attempt": 1,
            "max_attempts": 3,
            "scheduled_at": "",
            "started_at": None,
            "finished_at": None,
            "error_class": None,
            "error_message": xss_payload,
            "error_traceback": xss_payload,
            "trace_id": None,
            "payload": xss_payload,
            "metadata": xss_payload,
        },
        attempts=[],
        events=[],
    )
    assert "&lt;script&gt;" in html
    assert '<script>alert("xss")</script>' not in html


# ── Job detail traceback truncation regression ────────────────────


def test_job_detail_template_truncates_job_error_traceback(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """regression: job row error_traceback is truncated in the Job State section."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("job_detail.html")
    long_tb = "x" * 2500
    truncated_tb = long_tb[:1968] + "\n... (500 more characters)"
    html = template.render(
        job={
            "id": "00000000-0000-0000-0000-000000000005",
            "actor": "test",
            "queue": "default",
            "status": "failed",
            "priority": 0,
            "attempt": 1,
            "max_attempts": 3,
            "scheduled_at": "",
            "started_at": None,
            "finished_at": None,
            "error_class": "Error",
            "error_message": "boom",
            "error_traceback": truncated_tb,
            "trace_id": None,
            "payload": "{}",
            "metadata": "{}",
        },
        attempts=[],
        events=[],
    )
    assert "500 more characters" in html
    assert long_tb not in html


def test_job_detail_template_masks_credentials_in_legacy_error_columns(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """Admin job detail template masks credentials in legacy job and attempt
    error_message and error_traceback columns as defense in depth."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    template = bundle.templates.get_template("job_detail.html")
    job_secret = "legacy-job-secret-9911"
    attempt_secret = "legacy-attempt-secret-8822"
    job_dsn = f"postgresql://svc:{job_secret}@db.internal/app"
    attempt_dsn = f"postgresql://svc:{attempt_secret}@db.internal/app"
    html = template.render(
        job=_detail_job_data(
            status="failed",
            error_class="RuntimeError",
            error_message=f"connect failed: {job_dsn}",
            error_traceback=f"Traceback:\nRuntimeError: connect failed: {job_dsn}",
        ),
        attempts=[
            {
                "attempt": 1,
                "started_at": "2025-01-01T00:00:01+00:00",
                "finished_at": "2025-01-01T00:00:10+00:00",
                "outcome": "failed",
                "duration_ms": 9000,
                "worker_id": "00000000-0000-0000-0000-000000000099",
                "error_class": "RuntimeError",
                "error_message": f"attempt failed: {attempt_dsn}",
                "error_traceback": f"Traceback:\nRuntimeError: attempt failed: {attempt_dsn}",
            }
        ],
        events=[],
    )
    assert job_secret not in html
    assert attempt_secret not in html
    assert "postgresql://svc:***@db.internal/app" in html


def test_job_detail_template_masks_keep_xss_escaping_on_masked_output(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """The masking filters return plain text, so Jinja autoescape still
    escapes hostile markup AFTER the mask runs (no Markup escape hatch)."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    template = bundle.templates.get_template("job_detail.html")
    xss_payload = '<script>alert("xss")</script>'

    html = template.render(
        job=_detail_job_data(
            status="failed",
            error_class="Error",
            error_message=xss_payload,
            error_traceback=f"Traceback:\nError: {xss_payload}",
        ),
        attempts=[],
        events=[],
    )

    assert '<script>alert("xss")</script>' not in html
    assert "&lt;script&gt;" in html


def test_job_detail_template_detail_split_between_message_and_traceback(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """A legacy row carrying a credential and a Postgres DETAIL line gets the
    documented split: error_message drops the DETAIL row value and masks the
    credential, error_traceback masks the credential and KEEPS the DETAIL line
    for the operator inside the trust boundary."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    template = bundle.templates.get_template("job_detail.html")
    secret = "legacy-detail-secret-7770"
    dsn = f"postgresql://svc:{secret}@db.internal/app"
    row_value = "tenant-9911-SSN-078051120"
    message = f"connect failed {dsn}\nDETAIL:  Key (idempotency_key)=({row_value}) already exists."

    html = template.render(
        job=_detail_job_data(
            status="failed",
            error_class="RuntimeError",
            error_message=message,
            error_traceback=f"Traceback:\nRuntimeError: {message}",
        ),
        attempts=[],
        events=[],
    )

    assert secret not in html
    assert "postgresql://svc:***@db.internal/app" in html
    # The DETAIL row value survives exactly once -- in the traceback surface
    # that keeps it -- and never in the masked message cell.
    assert html.count(row_value) == 1
    message_cell = re.search(r'<dd class="text-sm text-red-600[^"]*">(.*?)</dd>', html, re.DOTALL)
    assert message_cell is not None
    assert "DETAIL" not in message_cell.group(1)
    assert row_value not in message_cell.group(1)


def test_job_detail_route_masks_credentials_before_the_traceback_display_cut(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any], stub_pool: _StubPool
) -> None:
    """regression: a legacy traceback credential straddling the 2000-character
    display cut must be masked BEFORE truncation -- the cut alone splits the
    credential from its '@' delimiter and ships the raw password inside the
    page, where a post-cut mask can no longer recognize it."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    secret = "straddle-secret-424"
    dsn = f"postgresql://svc:{secret}@db.internal/app"
    # The text window _truncate_traceback keeps before its own marker line:
    # 2000 minus the 27-character "... (NNN more characters)" marker.
    cut = 1973
    head = "T" * (cut - len("postgresql://svc:") - len(secret))
    long_tb = f"{head}{dsn}\n" + "T" * 500
    # Preconditions, or the test proves nothing: the raw cut falls exactly
    # between the password and its '@' (an unmasked cut would ship the
    # password with no delimiter left to mask on), while the masked DSN is
    # short enough to ride entirely inside the kept window.
    dsn_start = len(head)
    assert dsn_start + len("postgresql://svc:") + len(secret) == cut
    assert secret in long_tb[:cut] and long_tb[:cut].endswith(secret)
    assert dsn_start + len("postgresql://svc:***@db.internal/app") <= cut

    job_id = "00000000-0000-0000-0000-0000000000d1"
    stub_pool.scripts['SELECT * FROM "taskq".jobs WHERE id = $1'] = StubRecord(
        id=job_id,
        actor="sync_data",
        queue="default",
        status="failed",
        priority=0,
        attempt=3,
        max_attempts=3,
        retry_kind="transient",
        scheduled_at="2025-01-01T00:00:00+00:00",
        started_at="2025-01-01T00:00:01+00:00",
        finished_at="2025-01-01T00:00:10+00:00",
        progress_state=None,
        progress_seq=0,
        payload=None,
        metadata=None,
        result=None,
        error_class="RuntimeError",
        error_message="connect failed",
        error_traceback=long_tb,
        tags=[],
        trace_id=None,
        span_id=None,
        locked_by_worker=None,
        lock_expires_at=None,
        cancel_requested_at=None,
        cancel_phase=0,
        step_key=None,
        idempotency_key=None,
        idempotency_scope="",
        payload_schema_ver=1,
        schedule_to_close=None,
        start_to_close=None,
        heartbeat_timeout=None,
        last_heartbeat_at=None,
        result_size_bytes=None,
        result_expires_at=None,
        archived_at=None,
    )
    stub_pool.scripts['FROM "taskq".job_attempts WHERE job_id'] = []
    stub_pool.scripts['FROM "taskq".job_events WHERE job_id'] = []
    stub_pool.scripts["target_type = 'job' AND target_id"] = []

    client = make_app()
    response = client.get(f"/jobs/{job_id}")  # pyright: ignore[reportUnknownMemberType]  # Why: TestClient.get return type is Any.

    assert response.status_code == 200
    html = response.text
    assert secret not in html
    # The mask ran before the cut, so the masked DSN rides inside the kept
    # window and the page still reports that truncation happened.
    assert "postgresql://svc:***@db.internal/app" in html
    assert "more characters)" in html


# ── _normalize_row unit tests ──────────────────────────────────────────────


class TestNormalizeRow:
    def test_converts_uuid_to_string(self) -> None:
        uid = new_uuid()
        result = _normalize_row({"id": uid})
        assert isinstance(result["id"], str)
        assert result["id"] == str(uid)

    def test_converts_datetime_to_isoformat(self) -> None:
        dt = datetime(2025, 1, 15, 12, 30, 0, tzinfo=UTC)
        result = _normalize_row({"created_at": dt})
        assert result["created_at"] == "2025-01-15T12:30:00+00:00"

    def test_passes_through_tags_list(self) -> None:
        result = _normalize_row({"tags": ["urgent", "batch"]})
        assert result["tags"] == ["urgent", "batch"]

    def test_passes_through_string_values(self) -> None:
        result = _normalize_row({"status": "running", "actor": "test"})
        assert result == {"status": "running", "actor": "test"}

    def test_handles_mixed_row(self) -> None:
        uid = new_uuid()
        dt = datetime(2025, 6, 1, tzinfo=UTC)
        result = _normalize_row({"id": uid, "started_at": dt, "tags": ["a"], "name": "job1"})
        assert result["id"] == str(uid)
        assert result["started_at"] == dt.isoformat()
        assert result["tags"] == ["a"]
        assert result["name"] == "job1"

    def test_handles_empty_dict(self) -> None:
        assert _normalize_row({}) == {}


# ── _build_where: tags filter ───────────────────────────────────────────


def test_build_where_with_tags() -> None:
    """_build_where appends a tags overlap clause when tags is provided."""
    from taskq.web.admin.jobs import _build_where

    where_clause, params = _build_where(
        statuses=["pending"],
        actor=None,
        queue=None,
        time_from=None,
        time_to=None,
        identity_key=None,
        fairness_key=None,
        search=None,
        tags=["urgent", "batch"],
    )
    assert "tags &&" in where_clause
    assert params[-1] == ["urgent", "batch"]


# ── Filter input bounds: status duplicates/cap, tags caps ───────────────


def test_parse_job_statuses_dedupes_preserving_order() -> None:
    """A repeated status filter value is redundant, not an error - the
    closed set has 8 members, so duplicates only bloat the any() array
    bind."""
    from taskq.web.admin._constants import parse_job_statuses

    assert parse_job_statuses(["pending", "failed", "pending"]) == ["pending", "failed"]
    # Valid distinct requests are unchanged.
    assert parse_job_statuses(["succeeded", "failed"]) == ["succeeded", "failed"]


def test_parse_job_statuses_dedupes_a_long_repeated_list_rather_than_rejecting_it() -> None:
    """Invalid values are rejected before the dedup, so a list longer than the
    closed set can only be duplicates - which the dedup already absorbs. It is
    a well-formed request, not a 400."""
    from taskq.web.admin._constants import parse_job_statuses

    assert parse_job_statuses(["pending"] * 9) == ["pending"]


def test_parse_job_tags_length_cap_and_dedupes() -> None:
    from fastapi import HTTPException

    from taskq.web.admin._constants import parse_job_tags

    # Duplicates and whitespace are folded away, first-occurrence order.
    assert parse_job_tags("urgent, batch ,urgent") == ["urgent", "batch"]
    # Absent filter stays absent.
    assert parse_job_tags(None) is None
    # Valid requests unchanged.
    assert parse_job_tags("urgent,batch") == ["urgent", "batch"]
    # Interior colons in namespaced tags survive: the filter is
    # comma-delimited, so a colon is an opaque character within an item.
    assert parse_job_tags("tenant:acme, env:us-east:1") == ["tenant:acme", "env:us-east:1"]

    # No item-count cap: a long overlap filter is a valid query, and the
    # text[] bind and the O(n) parse cost nothing the URL length does not
    # already bound.
    many = [f"tag{i}" for i in range(64)]
    assert parse_job_tags(",".join(many)) == many

    # The enqueue side never stores a tag longer than MAX_TAG_LENGTH
    # (taskq._tags), so a longer filter term can never match anything.
    with pytest.raises(HTTPException) as exc_info:
        parse_job_tags("x" * 256)
    assert exc_info.value.status_code == 400


def test_jobs_route_accepts_duplicate_statuses(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """Duplicated status lists stay valid requests - the dedup absorbs them."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/jobs?status=pending&status=failed&status=pending")
    assert response.status_code == 200


def test_jobs_route_rejects_oversized_tags_but_not_many_tags(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    many = client.get("/jobs?tags=" + ",".join(f"tag{i}" for i in range(17)))
    assert many.status_code == 200
    too_long = client.get("/jobs?tags=" + "x" * 256)
    assert too_long.status_code == 400


def test_jobs_route_accepts_duplicate_tags(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/jobs?tags=urgent,batch,urgent")
    assert response.status_code == 200


async def test_jobs_route_filters_by_an_interior_colon_tag(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A namespaced tag survives the HTTP parse and exact text[] overlap query."""
    schema = module_pg_schema.schema_name
    matching_id = new_uuid()
    now = datetime.now(UTC)
    await clean_pg_conn.executemany(
        f"""INSERT INTO "{schema}".jobs (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                attempt, tags, created_at, scheduled_at)
            VALUES ($1, 'send_email', 'default', '{{}}'::jsonb, 3, 'transient',
                'pending', 0, $2, $3, $3)""",
        [
            (matching_id, ["tenant:acme", "env:us-east:1"], now),
            (new_uuid(), ["tenant:other"], now),
            (new_uuid(), ["tenant"], now),
        ],
    )

    page = _read_jobs_page(
        await _get_page(admin_app(module_pg_pool, schema), "/jobs?tags=tenant:acme")
    )

    assert list(page.rows) == [str(matching_id)]
    assert page.filter_values["tags"] == "tenant:acme"


def test_jobs_route_rejects_nul_in_text_filters(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """A %00 in any scalar text filter is a clean 400, not an asyncpg 22021 500.

    Every one of these is bound as a text parameter by ``_build_where``;
    asyncpg rejects a NUL with ``CharacterNotInRepertoireError`` (SQLSTATE
    22021) - the same driver-level class the client path already guards
    via ``JobFilter``'s NUL checks. The stub pool tolerates a NUL (200) and
    a real pool 500s; neither is the admin contract.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    for param in ("actor", "queue", "search", "identity_key", "fairness_key"):
        response = client.get(f"/jobs?{param}=bad%00name")
        assert response.status_code == 400, (param, response.status_code)
    # Time bounds bind as text::timestamptz - same bind class.
    for param in ("time_from", "time_to"):
        response = client.get(f"/jobs?{param}=2026-01-01T00:00:00%00Z")
        assert response.status_code == 400, (param, response.status_code)


def test_jobs_route_rejects_nul_in_tags_filter(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """Tags travel as a text[] bind - a NUL item is the same 22021 class."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/jobs?tags=urg%00ent")
    assert response.status_code == 400


def test_jobs_count_route_rejects_nul_in_text_filters(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """The count endpoint binds the same text params as /jobs."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    for param in ("actor", "queue"):
        response = client.get(f"/jobs/count?{param}=bad%00name")
        assert response.status_code == 400, (param, response.status_code)


# ── Unknown filter params: the page 400s, it never silently ignores ──────


def test_jobs_route_rejects_unknown_filter_params(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """A query param the page does not declare is a clean 400, not a
    200-unfiltered render: FastAPI drops undeclared params, so a mistyped
    filter would otherwise read as "show me everything" without a word."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/jobs?actr=send_email")
    assert response.status_code == 400
    assert "actr" in response.text
    # The control: every declared param keeps rendering.
    ok = client.get("/jobs?tab=live&actor=send_email&queue=default&live=on")
    assert ok.status_code == 200


# ── _build_order: blank sort defaults, unknown sort/order raises 400 ────


def test_build_order_blank_uses_default_and_unknown_sort_or_order_raises_400() -> None:
    """Blank sort picks the tab's default column; unknown sort or order fails closed with 400."""
    from fastapi import HTTPException

    from taskq.web.admin.jobs import _SORTABLE_LIVE, _build_order

    ordering = _build_order("", "asc", _SORTABLE_LIVE)
    first = next(iter(_SORTABLE_LIVE.values()))
    assert ordering.columns[0].name == first.name
    assert ordering.columns[0].kind == first.kind
    assert "ASC" in ordering.order_by_sql()

    with pytest.raises(HTTPException) as bad_sort:
        _build_order("nonexistent", "asc", _SORTABLE_LIVE)
    assert bad_sort.value.status_code == 400

    with pytest.raises(HTTPException) as bad_order:
        _build_order("created_at", "sideways", _SORTABLE_LIVE)
    assert bad_order.value.status_code == 400


def test_build_order_ties_the_id_tiebreaker_to_the_sort_direction() -> None:
    """``id`` runs WITH the primary column, in both directions.

    A row-wise tuple comparison can only express a page seam when every
    column of the tuple sorts the same way; an ``id`` pinned to one
    direction leaves half the sorts unpageable.
    """
    from taskq.web.admin.jobs import _SORTABLE_LIVE, _build_order

    for order in ("asc", "desc"):
        ordering = _build_order("created_at", order, _SORTABLE_LIVE)
        assert ordering.columns[-1].name == "id"
        assert {c.descending for c in ordering.columns} == {order == "desc"}


# ── _build_paginated_sql: cursor and direction ──────────────────────────


def test_build_paginated_sql_cursor_ts() -> None:
    """_build_paginated_sql builds a timestamptz cursor clause for ts columns."""
    from taskq.web.admin.jobs import _SORTABLE_LIVE, _build_paginated_sql

    sql, params = _build_paginated_sql(
        schema="taskq",
        table="jobs",
        cols="*",
        sortable=_SORTABLE_LIVE,
        where="status = ANY($1)",
        params=[["pending"]],
        cursor_at="2025-01-01T00:00:00+00:00",
        cursor_id="00000000-0000-0000-0000-000000000001",
        cursor_dir="next",
        sort="created_at",
        order="desc",
    )
    assert "timestamptz" in sql
    assert len(params) == 3


def test_build_paginated_sql_cursor_int() -> None:
    """_build_paginated_sql builds an int cursor clause for int columns."""
    from taskq.web.admin.jobs import _SORTABLE_LIVE, _build_paginated_sql

    sql, params = _build_paginated_sql(
        schema="taskq",
        table="jobs",
        cols="*",
        sortable=_SORTABLE_LIVE,
        where="status = ANY($1)",
        params=[["pending"]],
        cursor_at="2",
        cursor_id="00000000-0000-0000-0000-000000000001",
        cursor_dir="next",
        sort="attempt",
        order="asc",
    )
    assert "::int" in sql
    assert len(params) == 3


def test_build_paginated_sql_cursor_text_default() -> None:
    """_build_paginated_sql builds a default cursor clause for text columns."""
    from taskq.web.admin.jobs import _SORTABLE_LIVE, _build_paginated_sql

    sql, params = _build_paginated_sql(
        schema="taskq",
        table="jobs",
        cols="*",
        sortable=_SORTABLE_LIVE,
        where="status = ANY($1)",
        params=[["pending"]],
        cursor_at="send_email",
        cursor_id="00000000-0000-0000-0000-000000000001",
        cursor_dir="next",
        sort="actor",
        order="asc",
    )
    assert "timestamptz" not in sql
    assert "::int" not in sql
    assert len(params) == 3


def test_build_paginated_sql_prev_direction_reverses_order() -> None:
    """_build_paginated_sql wraps in a subquery with reversed order for prev direction."""
    from taskq.web.admin.jobs import _SORTABLE_LIVE, _build_paginated_sql

    sql, _params = _build_paginated_sql(
        schema="taskq",
        table="jobs",
        cols="*",
        sortable=_SORTABLE_LIVE,
        where="status = ANY($1)",
        params=[["pending"]],
        cursor_at="2025-01-01T00:00:00+00:00",
        cursor_id="00000000-0000-0000-0000-000000000001",
        cursor_dir="prev",
        sort="created_at",
        order="desc",
    )
    assert "SELECT * FROM (" in sql
    assert "ASC" in sql  # reversed from desc


def test_build_paginated_sql_prev_direction_without_a_cursor_is_the_first_page() -> None:
    """``cursor_dir=prev`` with no usable cursor has nothing to walk back
    from: the query is the unpaged first page, not the reversed tail of the
    result set."""
    from taskq.web.admin.jobs import _SORTABLE_LIVE, _build_paginated_sql

    for cursor_id in (None, "not-a-uuid"):
        sql, params = _build_paginated_sql(
            schema="taskq",
            table="jobs",
            cols="*",
            sortable=_SORTABLE_LIVE,
            where="status = ANY($1)",
            params=[["pending"]],
            cursor_at="2025-01-01T00:00:00+00:00",
            cursor_id=cursor_id,
            cursor_dir="prev",
            sort="created_at",
            order="desc",
        )
        assert "SELECT * FROM (" not in sql, cursor_id
        assert "ASC" not in sql, cursor_id
        assert params == [["pending"]], cursor_id


async def test_jobs_route_malformed_cursor_renders_the_first_page_without_a_prev_link(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A stale bookmark's cursor is dropped and the first page served; the
    page must then not claim to be paged-into. With one row and no more,
    neither a "Previous" nor a "Next" link may render - a link built from a
    cursor that was never applied walks the operator into the wrong page.
    The row is a real job the real list query serves."""
    schema = module_pg_schema.schema_name
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".jobs (
                id, actor, queue, payload, payload_schema_ver, max_attempts,
                retry_kind, status, priority, attempt, metadata,
                created_at, scheduled_at)
            VALUES ($1, 'send_email', 'default', '{{}}'::jsonb, 1, 3,
                'transient', 'pending', 0, 0, '{{}}'::jsonb, now(), now())""",
        new_uuid(),
    )
    app = FastAPI()
    bundle = create_router(module_pg_pool, schema=schema, base_path="")
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(
            "/jobs?tab=live&cursor_at=garbage&cursor_id=garbage&cursor_dir=prev"
        )
    assert response.status_code == 200
    assert "cursor_dir=prev" not in response.text
    assert "cursor_dir=next" not in response.text


@pytest.mark.parametrize(
    ("tab", "sort_col", "cursor_dir"),
    [
        ("live", "actor", "next"),
        ("live", "queue", "next"),
        ("live", "status", "prev"),
        ("archived", "actor", "next"),
        ("archived", "queue", "prev"),
        ("archived", "status", "next"),
    ],
)
def test_jobs_route_nul_text_cursor_falls_back_to_unpaged_first_page(
    monkeypatch: pytest.MonkeyPatch,
    make_app: Callable[..., Any],
    stub_pool: _StubPool,
    tab: str,
    sort_col: str,
    cursor_dir: str,
) -> None:
    """A NUL byte in ``cursor_at`` on any text-sorted column is malformed: the
    route must drop the cursor and serve the unpaged first page without
    executing the cursor-paged query or passing a NUL parameter to asyncpg."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    cursor_id = "00000000-0000-0000-0000-00000000000f"
    cursor_uuid = uuid.UUID(cursor_id)

    response = client.get(
        "/jobs",
        params={
            "tab": tab,
            "sort": sort_col,
            "order": "desc",
            "cursor_at": "bad\x00cursor",
            "cursor_id": cursor_id,
            "cursor_dir": cursor_dir,
        },
    )

    assert response.status_code == 200
    page = ServedPage()
    page.feed(response.text)
    config = json.loads(page.island("taskq-job-config"))
    assert config["cursorAt"] is None
    assert config["cursorId"] is None
    assert config["cursorDir"] is None
    assert "cursor_dir=prev" not in response.text

    fetch_calls = [call for conn in stub_pool.connections for call in conn.fetch_calls]
    assert fetch_calls, "expected the jobs list query to execute"
    for _sql, args in fetch_calls:
        assert not any(isinstance(arg, str) and "\x00" in arg for arg in args), (
            f"NUL-bearing cursor parameter reached the SQL driver: {args!r}"
        )
        assert cursor_uuid not in args, (
            f"cursor-paged query executed despite NUL in text cursor: {args!r}"
        )


# ── _parse_time_range: explicit instants vs. a relative window ──────────


def test_parse_time_range_explicit_from_to() -> None:
    """_parse_time_range returns explicit from/to (absolute, caller-owned
    instants) without consulting time_range; ``within`` stays None."""
    from taskq.web.admin.jobs import _parse_time_range

    result = _parse_time_range(
        time_range="1h",
        time_from="2025-01-01T00:00:00+00:00",
        time_to="2025-01-02T00:00:00+00:00",
    )
    assert result == ("2025-01-01T00:00:00+00:00", "2025-01-02T00:00:00+00:00", None)


def test_parse_time_range_named_range_resolves_to_interval() -> None:
    """A named range resolves to a timedelta (``within``) that _build_where
    evaluates against clock_timestamp() server-side, never to an absolute
    app-clock bound. Blank or absent values resolve to no within, and unknown
    values fail closed with HTTP 400."""
    from fastapi import HTTPException

    from taskq.web.admin.jobs import _parse_time_range

    assert _parse_time_range(time_range="1h", time_from=None, time_to=None) == (
        None,
        None,
        timedelta(hours=1),
    )
    assert _parse_time_range(time_range="", time_from=None, time_to=None) == (
        None,
        None,
        None,
    )
    assert _parse_time_range(time_range=None, time_from=None, time_to=None) == (
        None,
        None,
        None,
    )
    with pytest.raises(HTTPException) as exc_info:
        _parse_time_range(time_range="bogus", time_from=None, time_to=None)
    assert exc_info.value.status_code == 400


def test_build_where_binds_a_named_range_as_a_duration_not_an_instant() -> None:
    """No app-clock instant may reach the query for a relative window: the
    duration itself is bound, leaving the anchoring to the server.  (That the
    window really is measured from the database clock is pinned end-to-end
    against real Postgres in test_web_admin_integration.py.)"""
    from taskq.web.admin.jobs import _build_where

    _sql, params = _build_where(
        ["pending"], None, None, None, None, None, None, None, within=timedelta(hours=1)
    )

    assert timedelta(hours=1) in params
    assert not any(isinstance(p, datetime) for p in params)


# ── Pagination links must carry the active sort ─────────────────────────


def _render_job_table(stub_pool: _StubPool, **context: Any) -> str:
    """Render the jobs table partial with one paged row.

    The row's own fields are irrelevant here - every assertion in this
    section is about the pagination links, so the row exists only to make
    the table render at all.
    """
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    defaults: dict[str, Any] = {
        "jobs": [_render_job_table_row()],
        "tab": "archived",
        "statuses": ["failed"],
        "all_statuses": ["failed"],
        "active_statuses": [],
        "terminal_statuses": ["failed"],
        "has_next": True,
        "has_prev": True,
        "next_cursor_at": "2025-01-01T11:00:00",
        "next_cursor_id": str(new_uuid()),
        "prev_cursor_at": "2025-01-01T13:00:00",
        "prev_cursor_id": str(new_uuid()),
        "cursor_dir": "next",
        "live": "off",
    }
    return bundle.templates.get_template("_partials/job_table.html").render(
        **{**defaults, **context}
    )


def _render_job_table_row(**overrides: Any) -> dict[str, Any]:
    """One jobs-list row as the page hands it to the table partial."""
    row: dict[str, Any] = {
        "id": "abc-123",
        "actor": "send_email",
        "queue": "default",
        "status": "failed",
        "created_at": "2025-01-01T12:00:00",
        "scheduled_at": "2025-01-01T12:00:00",
        "started_at": None,
        "finished_at": None,
        "duration_ms": None,
        "attempt": 1,
        "max_attempts": 3,
        "retry_kind": "transient",
        "priority": 5,
        "identity_key": None,
        "fairness_key": None,
        "progress_state": None,
        "error_message": None,
    }
    row.update(overrides)
    return row


def _page_links(html: str) -> list[str]:
    """The Previous/Next hrefs, in document order."""
    return [
        line.split('href="', 1)[1].split('"', 1)[0]
        for line in html.splitlines()
        if "cursor_dir=" in line and 'href="' in line
    ]


def test_pagination_links_carry_the_active_sort(stub_pool: _StubPool) -> None:
    """Clicking a column header then Next must keep sorting by that column.

    The cursor encodes the value of the SORT column. A page link that
    drops ``sort``/``order`` sends that value back to be compared against
    the *default* column, so Next either serves nonsense or - as here,
    where the cursor no longer matches anything - silently re-serves the
    page the operator is already on.
    """
    links = _page_links(_render_job_table(stub_pool, sort="finished_at", order="asc"))

    assert links, "expected Previous and Next links"
    for href in links:
        assert "sort=finished_at" in href, href
        assert "order=asc" in href, href


def test_pagination_links_keep_the_filter_state(stub_pool: _StubPool) -> None:
    """Sort is added to the page links, not swapped in for the filters."""
    links = _page_links(
        _render_job_table(stub_pool, sort="finished_at", order="desc", actor_filter="send_email")
    )

    assert links
    for href in links:
        assert "actor=send_email" in href, href
        assert "status=failed" in href, href


def test_pagination_links_survive_an_empty_cursor_value(stub_pool: _StubPool) -> None:
    """A NULL sort value is an empty ``cursor_at``, not a dropped link.

    ``finished_at DESC NULLS last`` ends in the unfinished rows, so the
    seam between two of them carries no value - only the id.
    """
    links = _page_links(
        _render_job_table(stub_pool, sort="finished_at", order="desc", next_cursor_at="")
    )

    assert any("cursor_dir=next" in href and "cursor_at=&" in href for href in links), links


# ── Live-tab lease state: the zombie-running shape is visible ────────────


def _live_row(**overrides: Any) -> dict[str, Any]:
    """One live-tab row carrying the lock columns the lease cell reads."""
    row: dict[str, Any] = {
        "id": "abc-123",
        "actor": "send_email",
        "queue": "default",
        "status": "running",
        "created_at": "2025-01-01T12:00:00",
        "scheduled_at": "2025-01-01T12:00:00",
        "started_at": "2025-01-01T12:00:01",
        "finished_at": None,
        "duration_ms": None,
        # The live-span column _LIVE_COLS computes; None on every
        # non-running row.
        "running_for_ms": None,
        "attempt": 1,
        "max_attempts": 3,
        "priority": 5,
        "identity_key": None,
        "fairness_key": None,
        "progress_state": None,
        "error_message": None,
        "locked_by_worker": str(new_uuid()),
        "lock_expires_at": "2025-01-01T12:01:00",
        "lease_expired": False,
    }
    row.update(overrides)
    return row


def _render_live_table(stub_pool: _StubPool, jobs: list[dict[str, Any]]) -> str:
    """Render the jobs table partial on the live tab with *jobs*."""
    return _render_job_table(stub_pool, tab="live", jobs=jobs, statuses=["running"])


def test_live_jobs_list_fetches_the_lease_columns() -> None:
    """The live-tab list query must fetch ``lock_expires_at`` and compute
    ``lease_expired`` server-side (the DB clock wrote the lease; the row's
    expired-ness is a stored predicate, not a Python-clock guess)."""
    from taskq.web.admin.jobs import _LIVE_COLS

    cols = _LIVE_COLS.lower()
    assert "lock_expires_at" in cols, (
        "the live /jobs list must fetch lock_expires_at - a lease the page "
        "never selects can never be rendered"
    )
    assert "lease_expired" in cols, (
        "the live /jobs list must compute lease_expired server-side against "
        "the database clock - comparing the row's timestamptz in Python mixes "
        "clock domains on the one field where 'past' is the whole signal"
    )
    assert "cancel_phase = 0" in cols, (
        "the expired flag must carve out rows with a cancel in flight, the "
        "same carve-out taskq.jobs.running.lease_expired applies: the reclaim "
        "sweep deliberately waits out the cancel grace ladder for those rows, "
        "so their lease expiring mid-cancel is the protocol working, not a "
        "zombie, flagging them would page an operator onto a healthy cancel"
    )


def test_live_jobs_table_renders_lease_column_with_expired_badge(
    stub_pool: _StubPool,
) -> None:
    """A running row whose lease is past renders the lease state - expiry
    time plus the holding worker, with the expired state marked visually,
    following the status-badge pattern.

    The zombie shape (running, lease past, row still running) is exactly
    what the admin page must surface: without the lease column, an
    operator staring at /jobs sees a healthy running job.
    """
    worker_id = str(new_uuid())
    expired_row = _live_row(
        locked_by_worker=worker_id, lock_expires_at="2025-01-01T12:00:30", lease_expired=True
    )
    healthy_row = _live_row(lease_expired=False)

    html = _render_live_table(stub_pool, [expired_row, healthy_row])

    assert "Lease" in html, "the live tab must carry a Lease column"
    assert worker_id in html, (
        "the holding worker must render - which worker holds the stuck lease "
        "is the first question at 3am"
    )
    assert "expired" in html, (
        "an expired lease must be visually distinct from a live one - the "
        "zombie shape must not read as a healthy running job"
    )
    # The healthy row shows its lease time without the expired marking.
    healthy_cell_marker = ">12:01:00<" in html or "12:01:00" in html
    assert healthy_cell_marker, "a healthy running row must show its lease expiry"


def test_live_jobs_table_non_running_rows_have_no_lease_state(
    stub_pool: _StubPool,
) -> None:
    """Pending/terminal rows hold no lease - their lease cell renders the
    same muted dash every other empty cell uses, not a badge."""
    pending_row = _live_row(status="pending", lease_expired=False)
    pending_row.pop("locked_by_worker")
    pending_row.pop("lock_expires_at")
    pending_row.pop("lease_expired")

    html = _render_live_table(stub_pool, [pending_row])

    assert "Lease" in html
    assert "expired" not in html.replace("Lease", ""), (
        "a row that holds no lease must not render an expired badge - the "
        "badge means a running row's lease is past, nothing else"
    )


# ── Live-tab running_for: the running-longest number ────────────────────


def test_live_jobs_list_computes_running_for_server_side() -> None:
    """The live-tab list query must compute ``running_for_ms`` server-side
    against the database clock for running rows, the same
    single-arbiter shape the lease columns pin: ``started_at`` is
    database-written, so a Python-clock span would skew by the
    app-to-database offset, and a column the query never computes can
    never be rendered."""
    from taskq.web.admin.jobs import _LIVE_COLS

    cols = _LIVE_COLS.lower()
    assert "running_for_ms" in cols, (
        "the live /jobs list must compute running_for_ms: a running row's "
        "elapsed span is invisible on the one page an operator triages it from"
    )
    assert "clock_timestamp() - started_at" in cols, (
        "the elapsed span must be measured by the database clock in SQL, not "
        "reconstructed in Python from a started_at string"
    )
    assert "status = 'running'" in cols, (
        "the live span belongs to running rows only: a terminal row's "
        "settled duration is duration_ms"
    )


def test_live_jobs_table_renders_running_for_on_running_rows(
    stub_pool: _StubPool,
) -> None:
    """A running row renders its live elapsed span in the Duration cell:
    duration_ms is NULL while a job runs (no finished_at), so a dash
    in that cell hides exactly the rows an operator triaging
    the running-longest view needs a number on."""
    running_row = _live_row(running_for_ms=65_000)
    finished_row = _live_row(status="succeeded", duration_ms=1200)
    pending_row = _live_row(status="pending", started_at=None)

    html = _render_live_table(stub_pool, [running_row, finished_row, pending_row])

    assert "1m 5s" in html, "a running row's live span must render, not a dash"
    assert "still running" in html, (
        "the live span must be distinguishable from a settled duration: the "
        "tooltip is what keeps 1m 5s from reading as the job's final duration"
    )
    assert "1.2s" in html, "a finished row keeps its settled duration_ms"
    # The settled value renders unmarked; only the live span carries the
    # live tint, so the two cannot be confused in one scan.
    assert "text-yellow-700" in html


def test_live_jobs_table_settled_duration_wins_over_running_for(
    stub_pool: _StubPool,
) -> None:
    """duration_ms is the settled value and takes precedence: the fallback
    renders only when there is no duration to settle (a running row)."""
    both_row = _live_row(status="succeeded", duration_ms=2500, running_for_ms=65_000)

    html = _render_live_table(stub_pool, [both_row])

    assert "2.5s" in html
    assert "1m 5s" not in html, "a row that has settled must not render the live span beside it"


# ── started_at sort: running-longest view ───────────────────────────────


def test_started_at_is_a_sortable_column_on_both_tabs() -> None:
    """``started_at`` pages like the other timestamp columns.

    An operator answers "what has been running longest" with
    ``status=running&sort=started_at&order=asc``; that only works when the
    column joins the keyset ordering instead of falling back to the
    default (created_at) sort, which would silently re-serve one page.
    """
    from taskq.web.admin.jobs import _SORTABLE_ARCHIVE, _SORTABLE_LIVE

    assert "started_at" in _SORTABLE_LIVE
    assert "started_at" in _SORTABLE_ARCHIVE
    assert _SORTABLE_LIVE["started_at"].kind == "ts"
    assert _SORTABLE_LIVE["started_at"].nullable


def test_started_at_sort_pages_by_keyset() -> None:
    """sort=started_at builds a timestamptz cursor clause and NULLS last."""
    from taskq.web.admin.jobs import _SORTABLE_LIVE, _build_paginated_sql

    sql, params = _build_paginated_sql(
        schema="taskq",
        table="jobs",
        cols="*",
        sortable=_SORTABLE_LIVE,
        where="status = ANY($1)",
        params=[["running"]],
        cursor_at="2025-01-01T00:00:00+00:00",
        cursor_id="00000000-0000-0000-0000-000000000001",
        cursor_dir="next",
        sort="started_at",
        order="asc",
    )
    assert "timestamptz" in sql
    assert "started_at" in sql
    assert "NULLS LAST" in sql.upper()
    assert len(params) == 3


def test_started_at_sort_header_links_to_the_column(stub_pool: _StubPool) -> None:
    """The Started column header is a sort control, not a static label."""
    html = _render_job_table(
        stub_pool,
        tab="live",
        sort="started_at",
        order="asc",
    )
    assert "sort=started_at" in html
    assert "▲" in html  # active sort indicator rendered on the asc link


# ── Archived job detail: the event timeline reads the ledger ─────────────
#
# The detail route's archive arm renders events from the
# ledger read -- ``job_events`` is the one place the timeline lives (there
# is no job_events_archive), so the arm must read it exactly as the live
# arm does. The production-reachable state for an archived job is an empty
# ledger (the archive sweep's DELETE FROM jobs cascades job_events away),
# so the template's empty case says the history was removed at archive;
# these pins vouch for the arm's read-and-render contract itself: whatever
# the ledger holds for the job must render (pinned with stubbed ledger
# rows -- a state production cannot reach today, the forward-compatible
# property the read exists for).


class _ArchivedJobConnection(StubConnection):
    """
    fail-closed-exempt: the ledger-holds-events-for-an-archived-job row
    shape — an archived job whose job_events rows still exist. No honest
    driver can produce it: job_events.job_id carries REFERENCES jobs(id) ON
    DELETE CASCADE, so the archive sweep's own DELETE (the only path to
    jobs_archive) cascades the job's events away in the same statement, and
    an event INSERT after the archive fails the FK because the job row is
    gone. The pin exists for the forward-compatible contract (whatever the
    ledger holds must render) against the day that shape becomes
    producible; the statement-shape pin beside it
    (test_archived_job_detail_events_read_binds_the_path_job_id) drives the
    real archive arm over real PG with a recording proxy.

    Connection answering the archive arm's reads: no live row, the
    archive row, its archived attempts, and the event rows the
    ``job_events`` table still holds. Records every query so the pin can
    assert the events table was actually read for the archived job."""

    def __init__(self, job_row: StubRecord, events: list[StubRecord]) -> None:
        super().__init__(
            scripts={
                "set_config('statement_timeout'": "SELECT 1",
                "set_config('plan_cache_mode'": "SELECT 1",
            }
        )
        self._job_row = job_row
        self._events = events
        self.fetched_queries: list[str] = []

    async def fetchrow(self, query: str, *args: object) -> StubRecord | None:
        self.fetched_queries.append(query)
        if "AS pruned_through_id" in query:
            return StubRecord(
                pruned_through_id=0,
                pruned_updated_at=None,
                job_created_at=self._job_row["created_at"],
                timescaledb_present=False,
            )
        if "jobs_archive" in query:
            return self._job_row
        if ".jobs WHERE id = $1" in query:
            return None  # the live arm's read: the job is archived
        raise AssertionError(f"unmatched statement: {query}")

    async def fetch(self, query: str, *args: object) -> list[StubRecord]:
        self.fetched_queries.append(query)
        if "job_attempts_archive" in query:
            return []
        if "AND kind = $2" in query and len(args) > 1:
            return [event for event in self._events if event.get("kind") == args[1]]
        if "job_events" in query:
            return self._events
        if "admin_audit" in query:
            return []
        raise AssertionError(f"unmatched statement: {query}")


class _ArchivedJobPool(_StubPool):
    def __init__(self, conn: _ArchivedJobConnection) -> None:
        self._conn = conn

    def acquire(self, *, timeout: float | None = None) -> Any:
        conn = self._conn

        class _Ctx:
            async def __aenter__(self) -> _ArchivedJobConnection:
                return conn

            async def __aexit__(self, *args: object) -> None:
                pass

        return _Ctx()


class _StatementRecordingPool:
    """Recording proxy over the real pool: records every statement a page
    issues and lets each proceed untouched - COUNT, DON'T ANSWER (the
    house pattern of tests/test_cancel_where_bounded.py::_StatementRecordingPool)."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self.fetched_queries: list[str] = []
        #: The ``readonly`` flag of every transaction block the route opened.
        self.transactions: list[bool] = []

    @asynccontextmanager
    async def acquire(self, **kwargs: object) -> AsyncGenerator[Any, None]:
        async with self._pool.acquire(**kwargs) as conn:  # type: ignore[call-overload]  # Why: the real pool's acquire timeout kwarg passes through untouched.
            outer = self

            class _Recorder:
                def __init__(self, inner: Any) -> None:
                    self._inner = inner

                async def fetchrow(self, sql: str, *args: object) -> Any:
                    outer.fetched_queries.append(sql)
                    return await self._inner.fetchrow(sql, *args)

                async def fetch(self, sql: str, *args: object) -> Any:
                    outer.fetched_queries.append(sql)
                    return await self._inner.fetch(sql, *args)

                async def fetchval(self, sql: str, *args: object) -> Any:
                    outer.fetched_queries.append(sql)
                    return await self._inner.fetchval(sql, *args)

                def transaction(
                    self,
                    *,
                    readonly: bool = False,
                    isolation: str | None = None,
                    **kwargs: Any,
                ) -> Any:
                    outer.transactions.append(readonly)
                    return self._inner.transaction(readonly=readonly, isolation=isolation, **kwargs)

                def __getattr__(self, name: str) -> Any:
                    return getattr(self._inner, name)

            yield _Recorder(conn)


def _archived_job_row(job_id: uuid.UUID) -> StubRecord:
    """One jobs_archive row as ``SELECT *`` hands it to the route."""
    return StubRecord(
        id=job_id,
        actor="send_email",
        queue="default",
        status="succeeded",
        priority=0,
        attempt=1,
        max_attempts=3,
        retry_kind="transient",
        created_at=datetime(2025, 1, 1, tzinfo=UTC),
        scheduled_at=datetime(2025, 1, 1, tzinfo=UTC),
        started_at=datetime(2025, 1, 1, tzinfo=UTC),
        finished_at=datetime(2025, 1, 1, tzinfo=UTC),
        archived_at=datetime(2025, 1, 2, tzinfo=UTC),
        tags=[],
        payload={},
        metadata={},
        progress_state=None,
        error_class=None,
        error_message=None,
        error_traceback=None,
        trace_id=None,
    )


def _archived_job_events() -> list[StubRecord]:
    """The two events the archived job's ledger still holds."""
    return [
        StubRecord(
            job_id=new_uuid(),
            occurred_at=datetime(2025, 1, 1, 0, 0, 30, tzinfo=UTC),
            kind="state_change",
            detail='{"from": "running", "to": "succeeded"}',
        ),
        StubRecord(
            job_id=new_uuid(),
            occurred_at=datetime(2025, 1, 1, 0, 0, 31, tzinfo=UTC),
            kind="progress",
            detail='{"seq": 1, "percent": 100}',
        ),
    ]


def _archived_detail_client(monkeypatch: pytest.MonkeyPatch, conn: _ArchivedJobConnection) -> Any:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from taskq.web.admin import setup_admin_state

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(_ArchivedJobPool(conn))  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    return TestClient(app)


def test_archived_job_detail_renders_the_events_the_ledger_holds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The archive arm reads the job's events from ``job_events`` exactly
    as the live arm does: the ledger is the one place the event timeline
    lives, so whatever it holds for the archived job must render."""
    conn = _ArchivedJobConnection(_archived_job_row(new_uuid()), _archived_job_events())
    client = _archived_detail_client(monkeypatch, conn)

    response = client.get(f"/jobs/{conn._job_row['id']}")  # pyright: ignore[reportAttributeAccessUsage]  # Why: test stub; the row was just assigned.
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    html = response.text  # pyright: ignore[reportUnknownAttributeType]
    assert "No events recorded" not in html, (
        "the ledger holds this archived job's events: the page must "
        "render them, not claim the log is empty"
    )
    assert "state_change" in html
    assert "progress" in html
    # The events read binds this job's id: the archive arm must read the
    # same per-job ledger the live arm reads.
    assert any("job_events" in q for q in conn.fetched_queries), (
        "the archive arm never queried job_events"
    )


def test_job_detail_does_not_claim_pruned_decisions_never_existed(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """An empty retained page does not prove that no decisions were recorded."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    template = bundle.templates.get_template("job_detail.html")

    html = template.render(
        job=_detail_job_data(),
        attempts=[],
        events=[],
        decisions=[],
        decisions_possibly_pruned=True,
    )
    decisions = html.split("data-job-decisions", 1)[1].split("</section>", 1)[0]

    assert "No decisions remain in the retained event history." in decisions
    assert "No decisions recorded." not in decisions


def test_archived_job_detail_names_the_removed_decision_history(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An empty archived decision log says archive removed it, not that none existed."""
    conn = _ArchivedJobConnection(_archived_job_row(new_uuid()), [])
    client = _archived_detail_client(monkeypatch, conn)

    response = client.get(f"/jobs/{conn._job_row['id']}")  # pyright: ignore[reportAttributeAccessUsage]  # Why: test stub; the row was just assigned.

    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    html = response.text  # pyright: ignore[reportUnknownAttributeType]
    decisions = html.split("data-job-decisions", 1)[1].split("</section>", 1)[0]
    assert "Decision history is not retained past archive" in decisions
    assert "No decisions recorded." not in decisions
    assert 'data-job-lineage-archived="true"' in html
    assert "Lineage is not available for archived jobs" in html


@pytest.mark.parametrize(
    "nul_timestamp",
    [
        "2026-01-01T00:00:00+00:00\x00",
        "2026-01-01T00:00:00Z\x00",
        "2026-01-01T00:00:00\x00+00:00",
        "2026-01-01\x0000:00:00+00:00",
    ],
    ids=["trailing-offset", "trailing-z", "before-offset", "separator"],
)
def test_job_detail_rejects_decision_cursor_with_nul_byte_in_timestamp(
    monkeypatch: pytest.MonkeyPatch,
    nul_timestamp: str,
) -> None:
    """The admin job detail route answers 400 with the decision cursor error
    for a NUL-bearing timestamp instead of normalizing it and rendering 200."""
    job_id = new_uuid()
    conn = _ArchivedJobConnection(_archived_job_row(job_id), [])
    client = _archived_detail_client(monkeypatch, conn)

    response = client.get(
        f"/jobs/{job_id}",
        params={"decisions_cursor": f"{nul_timestamp}|1"},
    )

    assert response.status_code == 400
    assert "decision cursor" in response.text
    assert not any("occurred_at >" in query for query in conn.fetched_queries)


async def test_archived_job_detail_events_read_binds_the_path_job_id(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The events query the archive arm issues is the same per-job
    ``_EVENTS_SQL`` shape the live arm issues (ORDER BY occurred_at) -
    captured from the real pool while the arm reads a real jobs_archive
    row."""
    schema = module_pg_schema.schema_name
    jid = new_uuid()
    now = datetime.now(UTC)
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".jobs_archive (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                attempt, metadata, created_at, scheduled_at, started_at,
                finished_at, archived_at, expire_at)
            VALUES ($1, 'send_email', 'default', '{{}}'::jsonb, 3, 'transient',
                'succeeded'::{schema}.job_status, 1, '{{}}'::jsonb, $2, $2, $2,
                $2, $3, $4)""",
        jid,
        now,
        now + timedelta(days=1),
        now + timedelta(days=365),
    )
    recording = _StatementRecordingPool(module_pg_pool)
    app = FastAPI()
    bundle = create_router(recording, schema=schema, base_path="")  # pyright: ignore[reportArgumentType]  # Why: the recording proxy satisfies the checkout surface the router uses.
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get(f"/jobs/{jid}")
    assert resp.status_code == 200
    event_log_queries = [
        q for q in recording.fetched_queries if "SELECT * FROM" in q and "job_events" in q
    ]
    assert len(event_log_queries) == 1
    assert "ORDER BY occurred_at" in event_log_queries[0]


# ── error_class triage: exact filter, Error badge and count parity ───────
#
# Operators triage one failure class across both tabs, so the filter is exact
# equality (a substring match would answer with rows they did not name), the
# Error cell carries the class on every row, and the header's "of N" comes
# from the same predicate the rows do.

_FILTERED_ERROR_CLASS = "ValueError"
_ERROR_CLASS_BASE = datetime(2026, 9, 20, 12, 0, tzinfo=UTC)
_ERROR_CLASS_TABS = ("live", "archived")

#: (rows, error_class): the filtered class (one page over the page size, so a
#: page turn is exercised), a class that merely CONTAINS it (an ILIKE would
#: return it, exact equality must not), a different class, and rows carrying
#: none. The decoys are what a dropped filter serves instead of the tail.
_ERROR_CLASS_SPREAD: tuple[tuple[int, str | None], ...] = (
    (_PAGE_SIZE + 1, _FILTERED_ERROR_CLASS),
    (3, "ValueErrorInHandler"),
    (3, "TimeoutError"),
    (2, None),
)


def _error_class_plan() -> list[tuple[uuid.UUID, str | None, datetime]]:
    """One tab's seed as (id, error_class, created_at), a row per minute."""
    plan: list[tuple[uuid.UUID, str | None, datetime]] = []
    for rows, error_class in _ERROR_CLASS_SPREAD:
        for _ in range(rows):
            plan.append((new_uuid(), error_class, _ERROR_CLASS_BASE + timedelta(minutes=len(plan))))
    return plan


def _matching_ids_in_order(plan: list[tuple[uuid.UUID, str | None, datetime]]) -> list[str]:
    """The filtered rows in the tab's default order (created_at DESC, id DESC)."""
    matching = sorted(
        (row for row in plan if row[1] == _FILTERED_ERROR_CLASS),
        key=lambda row: (row[2], row[0]),
        reverse=True,
    )
    return [str(row[0]) for row in matching]


async def _seed_error_class_corpus(
    conn: asyncpg.Connection, schema: str, tab: str
) -> list[tuple[uuid.UUID, str | None, datetime]]:
    """Seed *tab*'s table with the spread; the returned plan is the oracle."""
    plan = _error_class_plan()
    if tab == "live":
        await conn.executemany(
            f"""INSERT INTO "{schema}".jobs (
                    id, actor, queue, payload, max_attempts, retry_kind, status,
                    attempt, metadata, created_at, scheduled_at, started_at,
                    finished_at, error_class)
                VALUES ($1, 'send_email', 'default', '{{}}'::jsonb, 3, 'transient',
                    'failed', 1, '{{}}'::jsonb, $2, $2, $2, $2, $3)""",
            [(job_id, created_at, error_class) for job_id, error_class, created_at in plan],
        )
        return plan
    await conn.executemany(
        f"""INSERT INTO "{schema}".jobs_archive (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                attempt, metadata, created_at, scheduled_at, started_at,
                finished_at, archived_at, expire_at, error_class)
            VALUES ($1, 'send_email', 'default', '{{}}'::jsonb, 3, 'transient',
                'failed', 1, '{{}}'::jsonb, $2, $2, $2, $2, $3, $4, $5)""",
        [
            (
                job_id,
                created_at,
                created_at + timedelta(days=1),
                created_at + timedelta(days=365),
                error_class,
            )
            for job_id, error_class, created_at in plan
        ],
    )
    return plan


class _JobsPageReader(HTMLParser):
    """The jobs page's observable render: table headings, rows, links, the
    filter form's control values, and its label associations.

    A row's cells are keyed by their column HEADING, so inserting a column
    cannot silently move an assertion onto a neighbouring cell. The filter
    values are read off the markup a browser would submit - every control
    type the form can carry (``input``, ``select``, ``textarea``), with a
    ``select`` recording its selected option - and labels are tracked for
    association, so an unassociated (orphan) label is detected directly.
    """

    def __init__(self) -> None:
        super().__init__()
        self.headings: list[str] = []
        self.rows: dict[str, dict[str, str]] = {}
        self.hrefs: list[str] = []
        self.filter_values: dict[str, str] = {}
        self.filter_input_ids: dict[str, str] = {}
        self.label_targets: set[str] = set()
        #: Squashed text of every label inside #job-filters that neither
        #: carries ``for`` nor wraps a form control.
        self.orphan_labels: list[str] = []
        self._in_filters = False
        self._row_id: str | None = None
        self._cells: list[str] = []
        self._text: list[str] | None = None
        self._open_labels: list[dict[str, Any]] = []
        self._current_select: str | None = None
        self._select_selected: str = ""
        self._current_textarea: str | None = None
        self._textarea_text: list[str] = []

    def _record_filter_control(self, attributes: dict[str, str | None], value: str) -> None:
        """A form control inside #job-filters: its submitted value and id,
        and the wrap-association of any label currently open around it.

        The wrapping association holds whether or not the control has a name:
        the combobox's checkboxes are display state with no name of their own
        (the hidden inputs submit the selection), and their labels still
        associate implicitly.
        """
        for label in self._open_labels:
            label["wrapped"] = True
        name = attributes.get("name")
        if name is None:
            return
        self.filter_values[name] = value
        control_id = attributes.get("id")
        if control_id is not None:
            self.filter_input_ids[name] = control_id

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attributes = dict(attrs)
        if tag == "form":
            self._in_filters = attributes.get("id") == "job-filters"
        elif tag == "label" and self._in_filters:
            target = attributes.get("for")
            if target is not None:
                self.label_targets.add(target)
            self._open_labels.append({"for": target, "wrapped": False, "parts": []})
        elif tag in ("input", "select", "textarea") and self._in_filters:
            self._record_filter_control(attributes, attributes.get("value") or "")
            if tag == "select":
                self._current_select = attributes.get("name")
                self._select_selected = ""
            elif tag == "textarea":
                self._current_textarea = attributes.get("name")
                self._textarea_text = []
        elif tag == "option" and self._current_select is not None:
            if "selected" in attributes:
                self._select_selected = attributes.get("value") or ""
        elif tag == "a":
            href = attributes.get("href")
            if href is not None:
                self.hrefs.append(href)
        elif tag in ("th", "td"):
            self._text = []
        elif tag == "tr":
            self._row_id = attributes.get("data-job-id")
            self._cells = []

    def handle_data(self, data: str) -> None:
        if self._text is not None:
            self._text.append(data)
        for label in self._open_labels:
            label["parts"].append(data)
        if self._current_textarea is not None:
            self._textarea_text.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag == "form":
            self._in_filters = False
            self._open_labels = []
        elif tag == "label" and self._open_labels:
            label = self._open_labels.pop()
            if label["for"] is None and not label["wrapped"]:
                self.orphan_labels.append(_squashed(label["parts"]))
        elif tag == "select" and self._current_select is not None:
            # A browser submits the selected option, or the first option's
            # value when none is marked selected.
            self.filter_values[self._current_select] = self._select_selected
            self._current_select = None
        elif tag == "textarea" and self._current_textarea is not None:
            self.filter_values[self._current_textarea] = _squashed(self._textarea_text)
            self._current_textarea = None
        elif tag == "th" and self._text is not None:
            self.headings.append(_squashed(self._text))
            self._text = None
        elif tag == "td" and self._text is not None:
            self._cells.append(_squashed(self._text))
            self._text = None
        elif tag == "tr" and self._row_id is not None:
            self.rows[self._row_id] = dict(zip(self.headings, self._cells, strict=False))
            self._row_id = None

    def cell(self, job_id: str, heading: str) -> str:
        return self.rows[job_id][heading]


def _squashed(text: list[str]) -> str:
    return " ".join("".join(text).split())


def _read_jobs_page(html: str) -> _JobsPageReader:
    reader = _JobsPageReader()
    reader.feed(html)
    return reader


async def _get_page(app: FastAPI, path: str) -> str:
    async with admin_client(app) as client:
        response = await client.get(path)
    assert response.status_code == 200, f"{path} -> {response.status_code}: {response.text[:400]}"
    return response.text


def _page_href(page: _JobsPageReader, direction: str) -> str:
    """The rendered page-turn href in *direction*."""
    candidates = [href for href in page.hrefs if f"cursor_dir={direction}" in href]
    assert len(candidates) == 1, f"expected exactly one {direction} link, got {candidates}"
    return candidates[0]


@pytest.mark.parametrize("tab", _ERROR_CLASS_TABS)
async def test_jobs_list_filters_an_exact_error_class_on_both_tabs(
    tab: str,
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """An exact error_class filter returns exactly the rows carrying that class.

    A substring-only row ("ValueErrorInHandler") and the NULL rows are the
    decoys: an ILIKE or a dropped predicate serves them, exact equality must
    not. The first page is the matching set in the tab's own order, and the
    submitted filter rides the form so the operator can see and edit it.
    """
    schema = module_pg_schema.schema_name
    plan = await _seed_error_class_corpus(clean_pg_conn, schema, tab)
    expected = _matching_ids_in_order(plan)

    page = _read_jobs_page(
        await _get_page(
            admin_app(module_pg_pool, schema),
            f"/jobs?tab={tab}&error_class={_FILTERED_ERROR_CLASS}",
        )
    )

    assert list(page.rows) == expected[:_PAGE_SIZE]
    decoys = {str(row[0]) for row in plan if row[1] != _FILTERED_ERROR_CLASS}
    assert not decoys & set(page.rows), "a row outside the exact match reached the page"
    assert {page.cell(job_id, "Error") for job_id in page.rows} == {_FILTERED_ERROR_CLASS}
    assert page.filter_values["error_class"] == _FILTERED_ERROR_CLASS


@pytest.mark.parametrize("tab", _ERROR_CLASS_TABS)
async def test_error_class_filter_survives_the_keyset_page_turn(
    tab: str,
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Sort headers and both page turns carry the filter: the second page is
    the matching tail, and Previous returns to the same filtered first page."""
    schema = module_pg_schema.schema_name
    plan = await _seed_error_class_corpus(clean_pg_conn, schema, tab)
    expected = _matching_ids_in_order(plan)
    app = admin_app(module_pg_pool, schema)

    page1 = _read_jobs_page(
        await _get_page(app, f"/jobs?tab={tab}&error_class={_FILTERED_ERROR_CLASS}")
    )
    assert list(page1.rows) == expected[:_PAGE_SIZE]

    sort_links = [href for href in page1.hrefs if "sort=" in href]
    assert sort_links, "the table's column headers must be sort links"
    for href in sort_links:
        assert f"error_class={_FILTERED_ERROR_CLASS}" in href, href

    next_href = _page_href(page1, "next")
    assert f"error_class={_FILTERED_ERROR_CLASS}" in next_href, next_href
    page2 = _read_jobs_page(await _get_page(app, next_href))
    assert list(page2.rows) == expected[_PAGE_SIZE:]

    previous_href = _page_href(page2, "prev")
    assert f"error_class={_FILTERED_ERROR_CLASS}" in previous_href, previous_href
    round_trip = _read_jobs_page(await _get_page(app, previous_href))
    assert list(round_trip.rows) == expected[:_PAGE_SIZE]


@pytest.mark.parametrize("tab", _ERROR_CLASS_TABS)
async def test_error_class_count_matches_the_header_and_the_count_route(
    tab: str,
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The header's filtered total is the filtered SET's size, not the page's
    row count, and /jobs/count answers the same number for the same filter.
    A blank field is no filter (the operator clearing it), not an equality
    against the empty string."""
    schema = module_pg_schema.schema_name
    plan = await _seed_error_class_corpus(clean_pg_conn, schema, tab)
    expected_count = len(_matching_ids_in_order(plan))
    app = admin_app(module_pg_pool, schema)
    # Neighbouring filters exercise the positional binds after error_class;
    # the broad window and common actor/queue leave the seed oracle unchanged.
    filter_params = {
        "queue": "default",
        "error_class": _FILTERED_ERROR_CLASS,
        "time_from": (_ERROR_CLASS_BASE - timedelta(minutes=1)).isoformat(),
        "time_to": (_ERROR_CLASS_BASE + timedelta(days=1)).isoformat(),
        "search": "send_email",
    }
    filters = urlencode(filter_params)

    html = await _get_page(app, f"/jobs?tab={tab}&{filters}")
    assert re.search(rf"of {expected_count}(?!\d)", html), "the header must count the filtered set"
    assert re.search(rf"of {_PAGE_SIZE}(?!\d)", html) is None, (
        "the header must not count the page's rows"
    )

    async with admin_client(app) as client:
        filtered = await client.get(f"/jobs/count?tab={tab}&{filters}")
        blank_filters = urlencode({**filter_params, "error_class": ""})
        blank = await client.get(f"/jobs/count?tab={tab}&{blank_filters}")
    assert filtered.json() == {"count": expected_count, "capped": False}
    assert blank.json() == {"count": len(plan), "capped": False}


@pytest.mark.parametrize("tab", _ERROR_CLASS_TABS)
def test_error_column_renders_the_class_or_a_dash(tab: str, stub_pool: _StubPool) -> None:
    """Every row carries an Error cell: the classifier name, or the muted dash
    when the row has no error (a success, or a failure that recorded none)."""
    page = _read_jobs_page(
        _render_job_table(
            stub_pool,
            tab=tab,
            jobs=[
                _render_job_table_row(
                    id="job-with-class", error_class="ValueError", running_for_ms=None
                ),
                _render_job_table_row(
                    id="job-without-class", error_class=None, running_for_ms=None
                ),
            ],
        )
    )

    assert "Error" in page.headings
    assert page.cell("job-with-class", "Error") == "ValueError"
    assert page.cell("job-without-class", "Error") == "—"


def test_error_class_is_escaped_in_the_cell_and_generated_urls(stub_pool: _StubPool) -> None:
    """A markup-bearing class renders as text and travels URL-encoded: no
    filter value may become executable markup or break a generated link."""
    payload = '<script>alert("xss")</script>'
    html = _render_job_table(
        stub_pool,
        error_class=payload,
        jobs=[_render_job_table_row(error_class=payload, running_for_ms=None)],
    )
    page = _read_jobs_page(html)
    assert payload not in html, "the cell or its title emitted executable markup"
    assert "&lt;script&gt;" in html
    assert page.cell("abc-123", "Error") == payload
    for href in (href for href in page.hrefs if "error_class=" in href):
        assert "%3Cscript%3E" in href, href
        assert "<script>" not in href


def test_error_class_filter_input_has_an_explicit_label(make_app: Callable[..., Any]) -> None:
    """The visible filter label targets the input's id for screen-reader and
    voice-control users; the placeholder is not its accessible name."""
    page = _read_jobs_page(make_app().get("/jobs").text)
    assert page.filter_input_ids["error_class"] in page.label_targets


def test_jobs_filter_actor_and_queue_inputs_have_explicit_labels(
    make_app: Callable[..., Any],
) -> None:
    """Every plain filter control in #job-filters (Actor and Queue included)
    must carry a native for/id label association so screen-reader and
    voice-control users get accessible names, and no label in the form may
    sit unassociated - an orphan caption would announce itself as a control
    name nothing owns."""
    page = _read_jobs_page(make_app().get("/jobs").text)
    plain_controls = (
        "actor",
        "queue",
        "time_range",
        "identity_key",
        "fairness_key",
        "search",
        "tags",
    )
    for field in (*plain_controls, "error_class"):
        assert field in page.filter_input_ids, f"{field} control has no id in #job-filters"
        assert page.filter_input_ids[field] in page.label_targets, (
            f"{field} control id={page.filter_input_ids[field]!r} has no matching <label for>"
        )
    assert not page.orphan_labels, (
        f"unassociated <label> elements in #job-filters: {page.orphan_labels}"
    )


def _container_attributes(html: str) -> dict[str, str | None]:
    """The attributes ``#job-table-container`` rendered with."""
    found: dict[str, str | None] = {}

    class _ContainerParser(HTMLParser):
        def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
            attribute_map = dict(attrs)
            if tag == "div" and attribute_map.get("id") == "job-table-container":
                found.update(attribute_map)

    _ContainerParser().feed(html)
    return found


async def test_htmx_job_table_fragment_carries_filtered_total_count_attribute(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """HTMX fragments for both populated and empty results must carry the
    server-computed filtered total on #job-table-container (data-total) so
    pagination and sort swaps update the header coherently without firing a
    duplicate /jobs/count query, and say that the total is exact rather than
    a cap's lower bound."""
    schema = module_pg_schema.schema_name
    plan = await _seed_error_class_corpus(clean_pg_conn, schema, "archived")
    expected_count = len(_matching_ids_in_order(plan))
    app = admin_app(module_pg_pool, schema)

    async with admin_client(app) as client:
        populated = await client.get(
            f"/jobs?tab=archived&error_class={_FILTERED_ERROR_CLASS}",
            headers={"HX-Request": "true"},
        )
        empty = await client.get(
            "/jobs?tab=archived&error_class=NoSuchErrorClass",
            headers={"HX-Request": "true"},
        )

    assert populated.status_code == 200
    assert empty.status_code == 200
    populated_attributes = _container_attributes(populated.text)
    assert populated_attributes.get("data-total") == str(expected_count)
    assert populated_attributes.get("data-total-capped") == "false"
    empty_attributes = _container_attributes(empty.text)
    assert empty_attributes.get("data-total") == "0"
    assert empty_attributes.get("data-total-capped") == "false"


def test_jobs_page_exposes_polite_status_region_and_focusable_table_container(
    make_app: Callable[..., Any],
    stub_pool: _StubPool,
) -> None:
    """Pagination and sort swaps need a programmatically focusable table
    container (tabindex='-1') and a single polite status region around the
    result count/range so assistive technology announces updated results."""
    full_html = make_app().get("/jobs").text
    populated_html = _render_job_table(stub_pool, jobs=[_render_job_table_row()])
    empty_html = _render_job_table(stub_pool, jobs=[])

    def _parse_region(
        html: str,
    ) -> tuple[dict[str, str | None], list[tuple[dict[str, str | None], str]]]:
        container: dict[str, str | None] = {}
        status_regions: list[tuple[dict[str, str | None], str]] = []

        class _A11yParser(HTMLParser):
            def __init__(self) -> None:
                super().__init__()
                self._status_stack: list[tuple[str, dict[str, str | None], list[str]]] = []

            def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
                attr_map = dict(attrs)
                if tag == "div" and attr_map.get("id") == "job-table-container":
                    container.update(attr_map)
                if attr_map.get("role") == "status" or attr_map.get("aria-live") == "polite":
                    self._status_stack.append((tag, attr_map, []))

            def handle_data(self, data: str) -> None:
                for _, _, parts in self._status_stack:
                    parts.append(data)

            def handle_endtag(self, tag: str) -> None:
                if self._status_stack and self._status_stack[-1][0] == tag:
                    _, attr_map, parts = self._status_stack.pop()
                    status_regions.append((attr_map, _squashed(parts)))

        _A11yParser().feed(html)
        return container, status_regions

    for fragment_name, html in (("populated", populated_html), ("empty", empty_html)):
        container_attrs, _ = _parse_region(html)
        assert container_attrs.get("tabindex") == "-1", (
            f"{fragment_name} #job-table-container must have tabindex='-1', got {container_attrs!r}"
        )

    full_container, status_regions = _parse_region(full_html)
    assert full_container.get("tabindex") == "-1"
    showing_regions = [
        attrs for attrs, text in status_regions if "Showing" in text and "results" in text
    ]
    assert len(showing_regions) == 1, (
        f"expected exactly one polite status region for result count, got {status_regions!r}"
    )
    assert showing_regions[0].get("role") == "status"
    assert showing_regions[0].get("aria-live") == "polite"


def test_an_empty_jobs_page_renders_zero_without_a_phantom_range(
    make_app: Callable[..., Any],
) -> None:
    """Zero matches have no phantom range, and no-JS text is Alpine's boot text."""
    html = make_app().get("/jobs").text

    assert '<span x-text="rangeText">0</span> results' in html
    assert (
        '<span class="sr-only" role="status" aria-live="polite" '
        'x-text="statusAnnouncement">Showing 0 results</span>' in html
    )
    assert "1\u20130" not in html


def test_live_refresh_switch_is_named_by_its_visible_label(
    make_app: Callable[..., Any],
) -> None:
    """The switch contains only its decorative knob, so its accessible name
    must come from the adjacent visible "Live refresh" label."""
    switch_attrs: dict[str, str | None] = {}
    label_parts: list[str] = []

    class _SwitchParser(HTMLParser):
        def __init__(self) -> None:
            super().__init__()
            self._in_label = False

        def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
            attr_map = dict(attrs)
            if attr_map.get("role") == "switch":
                switch_attrs.update(attr_map)
            if attr_map.get("id") == "live-refresh-label":
                self._in_label = True

        def handle_data(self, data: str) -> None:
            if self._in_label:
                label_parts.append(data)

        def handle_endtag(self, tag: str) -> None:
            if tag == "span" and self._in_label:
                self._in_label = False

    response = make_app().get("/jobs")
    assert response.status_code == 200
    _SwitchParser().feed(response.text)

    assert switch_attrs.get("aria-labelledby") == "live-refresh-label", switch_attrs
    assert _squashed(label_parts) == "Live refresh", label_parts


def test_error_class_round_trips_escaped_through_the_filter_form(
    make_app: Callable[..., Any],
) -> None:
    """The form renders the submitted class as an escaped input value, so a
    re-submit repeats the operator's filter instead of injecting markup."""
    payload = '<script>alert("xss")</script>'
    response = make_app().get("/jobs", params={"error_class": payload})
    assert response.status_code == 200
    assert payload not in response.text, "the submitted class reached the page as markup"
    assert _read_jobs_page(response.text).filter_values["error_class"] == payload


@pytest.mark.parametrize("route", ["/jobs", "/jobs/count"])
def test_error_class_filter_fails_closed_on_both_jobs_routes(
    route: str, make_app: Callable[..., Any]
) -> None:
    """Both routes share the filter's boundary: a NUL is a clean 400 (not the
    driver's opaque 500), an over-long value is 422, and a mistyped parameter
    is refused rather than silently counted as no filter."""
    client = make_app()
    assert client.get(route, params={"error_class": "bad\x00name"}).status_code == 400
    assert client.get(route, params={"error_class": "x" * 128}).status_code == 200
    assert client.get(route, params={"error_class": "x" * 129}).status_code == 422

    misspelt = client.get(route, params={"error_clas": _FILTERED_ERROR_CLASS})
    assert misspelt.status_code == 400
    assert "error_clas" in misspelt.text

    assert client.get(route, params={"error_class": _FILTERED_ERROR_CLASS}).status_code == 200


def test_jobs_count_refuses_the_table_only_live_toggle(make_app: Callable[..., Any]) -> None:
    """The count route declares only the filters it counts with. The live
    toggle is table-only UI state - it never narrows a count - so the route
    refuses it rather than silently counting as if it were a filter;
    test_the_count_route_accepts_every_rendered_job_filter pins that every
    filter control the page renders IS accepted."""
    response = make_app().get("/jobs/count", params={"live": "on"})
    assert response.status_code == 400
    assert "live" in response.text


async def test_the_count_route_accepts_every_rendered_job_filter(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The rendered #job-filters form and the count route's declared filter
    set must stay aligned: every control name the page renders (minus the
    table-only live toggle) is a parameter /jobs/count counts with, and a
    query composed from the rendered controls the way a browser submits
    them is accepted with the filtered set's size. A form field added
    without widening the route's declaration would 400 here instead of
    being silently never counted."""
    schema = module_pg_schema.schema_name
    now = datetime.now(UTC)
    await clean_pg_conn.executemany(
        f"""INSERT INTO "{schema}".jobs (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                attempt, metadata, created_at, scheduled_at, started_at,
                finished_at, error_class)
            VALUES ($1, 'send_email', 'default', '{{}}'::jsonb, 3, 'transient',
                'failed', 1, '{{}}'::jsonb, $2, $2, $2, $2, $3)""",
        [
            (new_uuid(), now, _FILTERED_ERROR_CLASS),
            # The decoy: a count that dropped the class filter returns 2.
            (new_uuid(), now, "TimeoutError"),
        ],
    )

    async with admin_client(admin_app(module_pg_pool, schema)) as client:
        page_response = await client.get(
            "/jobs",
            params={"tab": "live", "actor": "send_email", "error_class": _FILTERED_ERROR_CLASS},
        )
        assert page_response.status_code == 200, page_response.text
        page = _read_jobs_page(page_response.text)

        assert set(page.filter_values) - {"live"} <= set(_FILTER_PARAMS), (
            f"#job-filters renders a control /jobs/count does not declare: "
            f"{sorted(set(page.filter_values) - {'live'} - set(_FILTER_PARAMS))}"
        )

        # The browser's submission: the statically-valued rendered controls
        # verbatim (blank fields included - the route treats a blank as no
        # filter), the table-only live toggle dropped, and the two Alpine
        # :value-bound controls that carry no static value sent with real
        # ones - the tab under test, and a status the seeded rows carry (a
        # blank status is a 400 the route's own parser rejects, which a
        # browser never submits from an unchecked template checkbox).
        query: dict[str, str] = {
            name: value for name, value in page.filter_values.items() if name != "live"
        }
        query["tab"] = "live"
        query["status"] = "failed"
        response = await client.get("/jobs/count", params=query)

    assert response.status_code == 200, response.text
    assert response.json() == {"count": 1, "capped": False}


# ── The filtered total's cap ─────────────────────────────────────────────
#
# A whole-table COUNT(*) is unbounded work at this page's cadence (every
# render, HTMX swap, poll tick, and scripted count), so the header and
# /jobs/count stop counting at the cap and report the total as a lower bound:
# exact at or below it, "1,000+" above it. Every surface carries which one it
# is, so a script and an operator read the same number the same way.

#: The documented cap. Deliberately restated rather than imported from the
#: route: the number is a published contract (the header renders "1,000+",
#: ``docs/guides/admin-ui.md`` documents it), so changing it must fail here and
#: be a deliberate decision, not a drift the tests follow along with.
_TOTAL_CAP = 1000
#: The two sides of the cap, and the last exact count under it.
_TOTAL_BOUNDARIES = (999, 1000, 1001)
_COUNT_ACTOR = "cap_boundary"
_COUNT_BASE = datetime(2026, 9, 21, 12, 0, tzinfo=UTC)
#: Identifies the capped count statement among everything else a page reads.
#: The render tier's shared scripts answer it with an empty set; a test that
#: needs a populated total overwrites this entry.
_CAPPED_COUNT_FRAGMENT = "SELECT count(*) FROM (SELECT 1 FROM"
_NO_MATCH_SEARCH = "no_job_actor_matches_this_search"


def _job_config_island(html: str) -> dict[str, Any]:
    """The jobs page's inert config island, parsed as the browser does."""
    page = ServedPage()
    page.feed(html)
    page.close()
    return json.loads(page.island("taskq-job-config"))


def _total_display(rows: int) -> str:
    """How *rows* matching rows render: exact, or the cap's lower bound."""
    return f"{_TOTAL_CAP:,}+" if rows > _TOTAL_CAP else f"{rows:,}"


def test_a_capped_total_renders_as_a_lower_bound_on_the_page(
    make_app: Callable[..., Any], stub_pool: _StubPool
) -> None:
    """Above the cap the header states a floor, not a figure it did not count.

    The island and the swapped fragment both carry the flag, so the no-JS
    render, the component's boot state, and every later swap spell the total
    the same way; at or below the cap the count is exact and says so.
    """
    app = make_app()
    stub_pool.scripts["SELECT id, actor, queue, status, created_at, scheduled_at"] = [
        _render_job_table_row()
    ]
    stub_pool.scripts[_CAPPED_COUNT_FRAGMENT] = _TOTAL_CAP + 1

    capped_html = app.get("/jobs").text
    capped_config = _job_config_island(capped_html)
    capped_attributes = _container_attributes(capped_html)

    assert capped_config["totalCount"] == _TOTAL_CAP
    assert capped_config["totalCountCapped"] is True
    assert "1\u20131 of 1,000+</span> results" in capped_html, (
        "the visible range must render the lower bound, not the capped figure"
    )
    assert "Showing 1\u20131 of 1,000+ results" in capped_html, (
        "the polite announcement must carry the same lower bound"
    )
    assert capped_attributes["data-total"] == str(_TOTAL_CAP)
    assert capped_attributes["data-total-capped"] == "true"

    stub_pool.scripts[_CAPPED_COUNT_FRAGMENT] = 37
    exact_html = app.get("/jobs").text
    exact_config = _job_config_island(exact_html)
    exact_attributes = _container_attributes(exact_html)

    assert exact_config["totalCount"] == 37
    assert exact_config["totalCountCapped"] is False
    assert "of 37</span> results" in exact_html
    assert "1,000+" not in exact_html
    assert exact_attributes["data-total"] == "37"
    assert exact_attributes["data-total-capped"] == "false"


def test_the_table_fragment_reports_whether_its_total_is_a_lower_bound(
    stub_pool: _StubPool,
) -> None:
    """Both containers a swap can install carry the flag: a populated capped
    table and an empty exact one, from the same partial."""
    capped = _container_attributes(
        _render_job_table(stub_pool, total_count=_TOTAL_CAP, total_count_capped=True)
    )
    empty = _container_attributes(
        _render_job_table(stub_pool, jobs=[], total_count=0, total_count_capped=False)
    )

    assert (capped["data-total"], capped["data-total-capped"]) == (str(_TOTAL_CAP), "true")
    assert (empty["data-total"], empty["data-total-capped"]) == ("0", "false")


async def _seed_counted_jobs(
    conn: asyncpg.Connection, schema: str, tab: str, total_rows: int
) -> None:
    """Bulk-seed *total_rows* rows carrying the count test's actor."""
    if tab == "live":
        await conn.execute(
            f"""INSERT INTO "{schema}".jobs (
                    id, actor, queue, payload, max_attempts, retry_kind, status,
                    attempt, metadata, created_at, scheduled_at, started_at, finished_at)
                SELECT gen_random_uuid(), $1, 'default', '{{}}'::jsonb, 3, 'transient',
                    'failed', 1, '{{}}'::jsonb,
                    $2::timestamptz - n * interval '1 second',
                    $2::timestamptz - n * interval '1 second',
                    $2::timestamptz - n * interval '1 second',
                    $2::timestamptz - n * interval '1 second'
                FROM generate_series(1, $3::int) AS n""",
            _COUNT_ACTOR,
            _COUNT_BASE,
            total_rows,
        )
        return
    await conn.execute(
        f"""INSERT INTO "{schema}".jobs_archive (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                attempt, metadata, created_at, scheduled_at, started_at, finished_at,
                archived_at, expire_at)
            SELECT gen_random_uuid(), $1, 'default', '{{}}'::jsonb, 3, 'transient',
                'failed', 1, '{{}}'::jsonb,
                $2::timestamptz - n * interval '1 second',
                $2::timestamptz - n * interval '1 second',
                $2::timestamptz - n * interval '1 second',
                $2::timestamptz - n * interval '1 second',
                $2::timestamptz, $2::timestamptz + interval '365 days'
            FROM generate_series(1, $3::int) AS n""",
        _COUNT_ACTOR,
        _COUNT_BASE,
        total_rows,
    )


@pytest.mark.integration
@pytest.mark.parametrize("tab", _ERROR_CLASS_TABS)
@pytest.mark.parametrize("rows", _TOTAL_BOUNDARIES)
async def test_the_filtered_total_stops_at_the_cap_and_says_so_everywhere(
    tab: str,
    rows: int,
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """At the cap the total is exact; one row past it, it is a floor.

    The page header, the swapped fragment, the JSON island, and /jobs/count
    agree at every boundary on both tabs: one number with one meaning, so an
    operator and a script reading the same filter never see two answers.
    """
    schema = module_pg_schema.schema_name
    await _seed_counted_jobs(clean_pg_conn, schema, tab, rows)
    capped = rows > _TOTAL_CAP
    expected_count = _TOTAL_CAP if capped else rows
    display = _total_display(rows)
    shown_rows = min(rows, _PAGE_SIZE)
    app = admin_app(module_pg_pool, schema)
    query = urlencode({"tab": tab, "actor": _COUNT_ACTOR})

    html = await _get_page(app, f"/jobs?{query}")
    async with admin_client(app) as client:
        counted = await client.get("/jobs/count", params={"tab": tab, "actor": _COUNT_ACTOR})

    assert counted.status_code == 200, counted.text
    assert counted.json() == {"count": expected_count, "capped": capped}
    config = _job_config_island(html)
    assert config["totalCount"] == expected_count
    assert config["totalCountCapped"] is capped
    assert f"Showing 1\u2013{shown_rows} of {display} results" in html, (
        "the header must render the same total the count route reports"
    )
    attributes = _container_attributes(html)
    assert attributes["data-total"] == str(expected_count)
    assert attributes["data-total-capped"] == ("true" if capped else "false")


@pytest.mark.integration
async def test_both_jobs_surfaces_count_within_the_cap_in_a_read_only_transaction(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The cap is enforced by Postgres, not by arithmetic afterwards.

    Both surfaces send the same capped count statement - one row past the cap
    over the filtered set - and each statement runs inside its own READ ONLY
    transaction, so a whole-table count can never be issued by either route no
    matter what the result is then reported as.
    """
    schema = module_pg_schema.schema_name
    await _seed_counted_jobs(clean_pg_conn, schema, "live", 3)
    recording = _StatementRecordingPool(module_pg_pool)
    app = admin_app(recording, schema)  # pyright: ignore[reportArgumentType]  # Why: the recording proxy satisfies the pool surface the router uses.

    async with admin_client(app) as client:
        page = await client.get(f"/jobs?{urlencode({'tab': 'live', 'actor': _COUNT_ACTOR})}")
        counted = await client.get("/jobs/count", params={"tab": "live", "actor": _COUNT_ACTOR})

    assert page.status_code == 200, page.text[:400]
    assert counted.status_code == 200, counted.text[:400]
    count_statements = [q for q in recording.fetched_queries if _CAPPED_COUNT_FRAGMENT in q]
    assert len(count_statements) == 2, (
        f"the page and the count route must each send the capped count: {recording.fetched_queries}"
    )
    for statement in count_statements:
        assert f"LIMIT {_TOTAL_CAP + 1}" in statement, statement
        assert "actor ILIKE" in statement, statement
    assert recording.transactions and all(recording.transactions), (
        f"every bounded read must open a READ ONLY transaction: {recording.transactions}"
    )


async def _assert_stalled_jobs_surfaces_answer_timeouts(
    app: FastAPI,
    schema: str,
    pg_dsn: str,
    pool: asyncpg.Pool,
    query: str,
) -> None:
    """Hold the live jobs table, then prove both surfaces answer their own
    503 while the read is still blocked, and that nothing leaked afterwards."""
    async with pool.acquire() as conn:
        session_bound = await conn.fetchval("SHOW statement_timeout")

    locker = await asyncpg.connect(pg_dsn)
    try:
        await locker.execute("BEGIN")
        await locker.execute(f'LOCK TABLE "{schema}".jobs IN ACCESS EXCLUSIVE MODE')

        with structlog.testing.capture_logs() as captured:
            async with admin_client(app) as client:
                page = await client.get(f"/jobs?{query}", headers={"Accept": "text/html"})
                counted = await client.get(f"/jobs/count?{query}")

        assert page.status_code == 503, page.text[:400]
        assert page.headers["retry-after"] == "5"
        assert "text/html" in page.headers["content-type"]
        assert "The database query timed out" in page.text
        assert counted.status_code == 503, counted.text[:400]
        assert counted.headers["retry-after"] == "5"
        assert counted.json() == {"detail": "postgres_timeout"}
        timeout_logs = [e for e in captured if e.get("event") == "admin-postgres-timeout"]
        assert len(timeout_logs) == 2, captured
        assert [e["path"] for e in timeout_logs] == ["/jobs", "/jobs/count"]
        assert [e["operation"] for e in timeout_logs] == ["jobs-page", "jobs-count"]
        assert [e["timeout_kind"] for e in timeout_logs] == ["statement", "statement"]
        assert [e["error_type"] for e in timeout_logs] == [
            "QueryCanceledError",
            "QueryCanceledError",
        ]
        assert [e["schema"] for e in timeout_logs] == [schema, schema]
        assert [e["tab"] for e in timeout_logs] == ["live", "live"]
        assert await count_granted_access_exclusive_locks(locker, f'"{schema}".jobs') == 1, (
            "only the locker may hold jobs ACCESS EXCLUSIVE when both timeout 503s are answered"
        )
    finally:
        await locker.execute("ROLLBACK")
        await locker.close()

    async with pool.acquire() as conn:
        assert await conn.fetchval("SHOW statement_timeout") == session_bound, (
            "the transaction-local bound must not outlive the aborted read"
        )


@pytest.mark.integration
@pytest.mark.parametrize(
    ("extra_filters", "expected_count"),
    [({}, 3), ({"search": _NO_MATCH_SEARCH}, 0)],
    ids=["stalled", "zero-match-search"],
)
async def test_a_stalled_jobs_read_answers_each_surfaces_timeout_and_recovers(
    extra_filters: dict[str, str],
    expected_count: int,
    pg_dsn: str,
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A blocked read is cancelled by its own statement bound, so each surface
    answers its own 503 instead of hanging, the pooled connection keeps no
    session-wide bound, and the next request succeeds.

    The zero-match `search` run drives the same stall through the unindexed
    leading-wildcard ILIKE the capped count cannot stop early on: the
    predicate that makes counting expensive is the one under test.
    """
    schema = module_pg_schema.schema_name
    await _seed_counted_jobs(clean_pg_conn, schema, "live", 3)
    app = admin_app(module_pg_pool, schema)
    query = urlencode({"tab": "live", "actor": _COUNT_ACTOR, **extra_filters})

    await _assert_stalled_jobs_surfaces_answer_timeouts(app, schema, pg_dsn, module_pg_pool, query)

    async with admin_client(app) as client:
        recovered = await client.get(f"/jobs/count?{query}")
    assert recovered.status_code == 200, recovered.text
    assert recovered.json() == {"count": expected_count, "capped": False}


@pytest.mark.integration
async def test_a_tiny_outer_deadline_answers_503_on_both_jobs_surfaces(
    monkeypatch: pytest.MonkeyPatch,
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The aggregate deadline is a real bound, not a comment: with it expired
    the page and the count route both answer 503 rather than reading on."""
    schema = module_pg_schema.schema_name
    await _seed_counted_jobs(clean_pg_conn, schema, "live", 3)
    app = admin_app(module_pg_pool, schema)
    monkeypatch.setattr(jobs_module, "PAGE_READ_DEADLINE_S", 0.0)
    monkeypatch.setattr(jobs_module, "SINGLE_READ_DEADLINE_S", 0.0)

    async with admin_client(app) as client:
        page = await client.get("/jobs", headers={"Accept": "text/html"})
        counted = await client.get("/jobs/count")

    assert page.status_code == 503
    assert page.headers["retry-after"] == "5"
    assert "The database query timed out" in page.text
    assert counted.status_code == 503
    assert counted.json() == {"detail": "postgres_timeout"}


async def test_jobs_list_queries_never_read_the_error_text(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Both tabs' list statements select error_class and never error_message
    or error_traceback: the message is actor-derived text with no storage
    bound, so reading it here would drag a TOASTed value per row, per poll."""
    schema = module_pg_schema.schema_name
    for tab in _ERROR_CLASS_TABS:
        await _seed_error_class_corpus(clean_pg_conn, schema, tab)
    recording = _StatementRecordingPool(module_pg_pool)
    app = admin_app(recording, schema)  # pyright: ignore[reportArgumentType]  # Why: the recording proxy satisfies the pool surface the router uses.

    for tab in _ERROR_CLASS_TABS:
        await _get_page(app, f"/jobs?tab={tab}&error_class={_FILTERED_ERROR_CLASS}")

    statements = recording.fetched_queries
    projections = [sql for sql in statements if sql.startswith("SELECT id, actor, queue, status")]
    assert len(projections) == len(_ERROR_CLASS_TABS), (
        f"expected one list statement per tab, got {projections}"
    )
    for sql in projections:
        projection = sql.split(" FROM ", 1)[0]
        assert "error_class" in projection, f"the Error cell's column was not selected: {sql}"
    offenders = [sql for sql in statements if "error_message" in sql or "error_traceback" in sql]
    assert not offenders, f"a page query read the TOAST-able error text: {offenders}"


# ── Worker references: lease and attempt cells link to /workers/{id} ─────
#
# Which worker holds a job, and which worker ran each attempt, are lease and
# attempt facts an operator follows to that worker's own page. The links are
# base_path-prefixed, and an absent worker reference stays the plain marker
# rather than a link to nowhere.


def test_live_jobs_table_links_the_holding_worker_to_its_page(
    stub_pool: _StubPool,
) -> None:
    worker_id = str(new_uuid())
    html = _render_job_table(
        stub_pool,
        tab="live",
        jobs=[_live_row(locked_by_worker=worker_id)],
        statuses=["running"],
        base_path="/taskq/admin",
    )
    assert f'href="/taskq/admin/workers/{worker_id}"' in html


def test_live_jobs_table_links_the_worker_when_the_lease_expiry_is_missing(
    stub_pool: _StubPool,
) -> None:
    """A restored or directly written running row can name its holder without
    a lease expiry; the worker reference remains useful without the time."""
    worker_id = str(new_uuid())
    html = _render_live_table(
        stub_pool, [_live_row(locked_by_worker=worker_id, lock_expires_at=None)]
    )
    assert f'href="/workers/{worker_id}"' in html


def test_live_jobs_table_links_the_worker_on_an_expired_lease(
    stub_pool: _StubPool,
) -> None:
    """The zombie shape links its holder too: the expired badge and tooltip
    survive the link, so the row still reads as expired first."""
    worker_id = str(new_uuid())
    html = _render_live_table(
        stub_pool, [_live_row(locked_by_worker=worker_id, lease_expired=True)]
    )
    assert f'href="/workers/{worker_id}"' in html
    assert re.search(r"<span[^>]*>expired</span>", html)


def test_live_jobs_table_renders_no_worker_link_when_the_holder_is_unknown(
    stub_pool: _StubPool,
) -> None:
    """A lease whose locking worker id is absent renders the unknown marker,
    never a link built from an empty value."""
    row = _live_row()
    row.pop("locked_by_worker")
    html = _render_live_table(stub_pool, [row])
    assert "/workers/" not in html
    assert re.search(r"<span[^>]*>\?</span>", html)


def test_live_jobs_table_worker_lease_link_and_unknown_holder_expose_accessible_names(
    stub_pool: _StubPool,
) -> None:
    """The worker lease link must identify its destination as a worker via
    accessible text (without overriding the visible prefix with aria-label),
    and the unknown-holder state must expose its meaning as accessible text
    rather than a hover-only title attribute."""
    worker_id = str(new_uuid())
    linked_html = _render_live_table(stub_pool, [_live_row(locked_by_worker=worker_id)])

    worker_links: list[tuple[dict[str, str | None], str]] = []

    class _WorkerLinkParser(HTMLParser):
        def __init__(self) -> None:
            super().__init__()
            self._active: tuple[dict[str, str | None], list[str]] | None = None

        def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
            if tag == "a":
                attr_map = dict(attrs)
                if f"/workers/{worker_id}" in (attr_map.get("href") or ""):
                    self._active = (attr_map, [])

        def handle_data(self, data: str) -> None:
            if self._active is not None:
                self._active[1].append(data)

        def handle_endtag(self, tag: str) -> None:
            if tag == "a" and self._active is not None:
                attr_map, parts = self._active
                worker_links.append((attr_map, _squashed(parts)))
                self._active = None

    _WorkerLinkParser().feed(linked_html)
    assert len(worker_links) == 1, f"expected one worker link, got {worker_links!r}"
    link_attrs, link_text = worker_links[0]
    assert "aria-label" not in link_attrs, (
        "worker lease link must not override visible text with aria-label"
    )
    assert worker_id[:8] in link_text
    assert "worker" in link_text.lower(), (
        f"worker lease link accessible text must identify it as a worker, got {link_text!r}"
    )

    unknown_row = _live_row()
    unknown_row.pop("locked_by_worker")
    unknown_page = _read_jobs_page(_render_live_table(stub_pool, [unknown_row]))
    lease_text = unknown_page.cell(str(unknown_row["id"]), "Lease")
    assert "unknown worker" in lease_text.lower(), (
        f"unknown lease holder must expose accessible text, not title-only '?': {lease_text!r}"
    )


def test_job_detail_template_attempt_without_a_worker_renders_the_dash(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """An attempt row whose worker_id was cleared (the workers FK is ON
    DELETE SET NULL) renders the dash every empty cell uses, not a link."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("job_detail.html")
    job_data = _detail_job_data(locked_by_worker=None)
    attempts_data: list[dict[str, object]] = [
        {
            "attempt": 1,
            "started_at": "2025-01-01T00:00:01+00:00",
            "finished_at": "2025-01-01T00:00:10+00:00",
            "outcome": "succeeded",
            "duration_ms": 9000,
            "worker_id": None,
            "error_class": None,
            "error_message": None,
            "error_traceback": None,
        }
    ]
    html = template.render(job=job_data, attempts=attempts_data, events=[])
    assert "/workers/" not in html
    assert "Attempt History" in html
    assert re.search(r"<td[^>]*>—</td>", html)


def test_job_detail_renders_a_dash_when_no_worker_holds_the_job(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """An unlocked job keeps its Job State field with the plain empty marker."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    html = bundle.templates.get_template("job_detail.html").render(
        job=_detail_job_data(locked_by_worker=None), attempts=[], events=[]
    )

    assert re.search(r"<dt[^>]*>Locked By Worker</dt>\s*<dd[^>]*>—</dd>", html)
    assert "/workers/" not in html


async def test_served_pages_link_each_worker_reference_to_the_worker_page(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The seeded row's own values flow through the routes into the links: the
    live list's lease cell and the job page's Locked By Worker / attempt
    Worker cells all point at /workers/{id} under the mount prefix."""
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()
    job_id = new_uuid()
    prefix = "/taskq/admin"
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".workers (id, hostname, pid, queues)
            VALUES ($1, 'worker-1', 4321, '{{"default"}}'::text[])""",
        worker_id,
    )
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".jobs (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                attempt, scheduled_at, started_at, locked_by_worker, lock_expires_at)
            VALUES ($1, 'send_email', 'default', '{{}}'::jsonb, 3, 'transient',
                'running', 1, now(), now(), $2, now() + interval '60 seconds')""",
        job_id,
        worker_id,
    )
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".job_attempts (
                job_id, attempt, started_at, finished_at, outcome, duration_ms,
                worker_id)
            VALUES ($1, 1, now() - interval '5 minutes',
                now() - interval '4 minutes', 'failed', 60000, $2)""",
        job_id,
        worker_id,
    )

    app = admin_app(module_pg_pool, schema, base_path=prefix)
    list_html = await _get_page(app, f"{prefix}/jobs?status=running")
    detail_html = await _get_page(app, f"{prefix}/jobs/{job_id}")
    worker_href = f'href="{prefix}/workers/{worker_id}"'
    assert list_html.count(worker_href) == 1, "the live list's lease cell must link the holder"
    # Both the Job State's Locked By Worker and the attempt's Worker cell.
    assert detail_html.count(worker_href) == 2, (
        "the job page must link the locking worker and the attempt's worker"
    )


async def test_job_detail_renders_lineage_links_and_recorded_decisions(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The job detail page renders Parent / Root / Children lineage links
    (JobInspector.get_job_tree + list_children), honors the mounted base_path,
    and renders recorded decisions (JobInspector.list_decisions) escaped."""
    schema = module_pg_schema.schema_name
    prefix = "/taskq/admin"
    root_id = new_uuid()
    child_id = new_uuid()
    grandchild_id = new_uuid()
    sibling_id = new_uuid()
    orphan_id = new_uuid()

    async def insert_job(
        job_id: uuid.UUID,
        *,
        parent_id: uuid.UUID | None = None,
        metadata: dict[str, object] | None = None,
    ) -> None:
        await clean_pg_conn.execute(
            f"""INSERT INTO "{schema}".jobs (
                    id, actor, queue, payload, max_attempts, retry_kind, status,
                    attempt, parent_id, metadata, created_at, finished_at)
                VALUES ($1, 'sub_job', 'default', '{{}}'::jsonb, 3, 'transient',
                    'succeeded', 1, $2, $3::jsonb, now() - interval '1 minute', now())""",
            job_id,
            parent_id,
            json.dumps(metadata or {}),
        )

    await insert_job(root_id)
    await insert_job(child_id, parent_id=root_id, metadata={"root_job_id": str(root_id)})
    await insert_job(grandchild_id, parent_id=child_id, metadata={"root_job_id": str(root_id)})
    await insert_job(sibling_id, parent_id=root_id, metadata={"root_job_id": str(root_id)})
    missing_parent_id = new_uuid()
    await insert_job(orphan_id, parent_id=missing_parent_id)

    decision = {
        "version": 1,
        "origin": "actor",
        "name": "route.choice",
        "outcome": "approve",
        "reason": '<script>alert("xss")</script> approve the child',
        "alternatives": ["approve", "reject"],
        "correlation_key": "corr-1",
        "data": {"note": "<b>chosen</b>"},
        "step_key": "child_step",
        "map_index": None,
        "attempt": 1,
        "claim_epoch": 0,
        "iteration": None,
    }
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".job_events (job_id, kind, detail) '
        "VALUES ($1, 'decision', $2::jsonb)",
        child_id,
        json.dumps(decision),
    )

    app = admin_app(module_pg_pool, schema, base_path=prefix)
    child_html = await _get_page(app, f"{prefix}/jobs/{child_id}")
    # Parent / Root / Children links honor the mounted base_path.
    assert f'href="{prefix}/jobs/{root_id}"' in child_html
    assert f'href="{prefix}/jobs/{grandchild_id}"' in child_html
    assert 'data-job-lineage-complete="true"' in child_html
    assert "data-job-lineage-parent" in child_html
    assert "data-job-lineage-root" in child_html
    assert "data-job-lineage-children" in child_html
    # The recorded decision renders, with hostile markup escaped.
    assert 'data-job-decision="route.choice"' in child_html
    assert 'data-job-decision-origin="actor"' in child_html
    decision_region = child_html.split('aria-label="Recorded decisions"', 1)[1].split(">", 1)[0]
    assert 'tabindex="0"' in decision_region
    assert "approve the child" in child_html
    assert "&lt;script&gt;" in child_html
    assert '<script>alert("xss")</script>' not in child_html
    assert "&lt;b&gt;chosen" in child_html
    assert "<b>chosen</b>" not in child_html

    root_html = await _get_page(app, f"{prefix}/jobs/{root_id}")
    assert f'href="{prefix}/jobs/{child_id}"' in root_html
    assert f'href="{prefix}/jobs/{sibling_id}"' in root_html
    assert "No decisions recorded." in root_html

    orphan_html = await _get_page(app, f"{prefix}/jobs/{orphan_id}")
    assert 'data-job-lineage-complete="false"' in orphan_html
    assert 'data-job-lineage-incomplete="missing_parent"' in orphan_html
    assert "Lineage incomplete" in orphan_html


async def test_job_detail_links_a_live_workflow_parent_without_calling_it_missing(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """An actor below a workflow step keeps a truthful link to its live parent."""
    schema = module_pg_schema.schema_name
    prefix = "/taskq/admin"
    root_id = new_uuid()
    connector_id = new_uuid()
    child_id = new_uuid()
    flow_id = new_uuid()
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".jobs (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                attempt, parent_id, metadata, step_key, created_at, finished_at,
                fairness_key)
            VALUES
                ($1, 'sub_job', 'default', '{{}}'::jsonb, 3, 'transient',
                 'succeeded', 1, NULL, '{{}}'::jsonb, NULL, now(), now(), NULL),
                ($2, 'wf', 'default', '{{}}'::jsonb, 3, 'transient',
                 'succeeded', 1, $1, $4::jsonb, 'step_a', now(), now(), $6),
                ($3, 'sub_job', 'default', '{{}}'::jsonb, 3, 'transient',
                 'succeeded', 1, $2, $5::jsonb, NULL, now(), now(), NULL)""",
        root_id,
        connector_id,
        child_id,
        json.dumps({"flow_id": str(flow_id), "root_job_id": str(root_id)}),
        json.dumps({"root_job_id": str(root_id)}),
        str(flow_id),
    )

    app = admin_app(module_pg_pool, schema, base_path=prefix)
    html = await _get_page(app, f"{prefix}/jobs/{child_id}")
    parent = html.split("data-job-lineage-parent", 1)[1].split("</div>", 1)[0]

    assert 'data-job-lineage-complete="true"' in html
    assert f'href="{prefix}/jobs/{connector_id}"' in parent
    assert "workflow step" in parent
    assert "not in the live jobs table" not in parent


async def test_job_detail_names_lineage_and_decision_page_truncation(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The page names tree, direct-child, and decision history bounds honestly."""
    schema = module_pg_schema.schema_name
    root_id = new_uuid()
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".jobs (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                attempt, created_at, finished_at)
            VALUES ($1, 'sub_job', 'default', '{{}}'::jsonb, 3, 'transient',
                'succeeded', 1, now(), now())""",
        root_id,
    )
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".jobs (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                attempt, parent_id, metadata, created_at, finished_at)
            SELECT uuidv7(), 'sub_job', 'default', '{{}}'::jsonb, 3, 'transient',
                'succeeded', 1, $1, jsonb_build_object('root_job_id', $2::text),
                now(), now()
            FROM generate_series(1, 201)""",
        root_id,
        str(root_id),
    )
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".job_events (job_id, kind, detail)
            SELECT $1, 'decision', jsonb_build_object(
                'version', 1, 'origin', 'actor', 'name', 'route.choice',
                'outcome', 'approve')
            FROM generate_series(1, 101)""",
        root_id,
    )

    app = admin_app(module_pg_pool, schema)
    html = await _get_page(app, f"/jobs/{root_id}")

    assert 'data-job-lineage-complete="false"' in html
    assert 'data-job-lineage-truncated="true"' in html
    assert 'data-job-lineage-incomplete="node_limit"' in html
    assert "Lineage truncated at the node limit" in html
    assert "More child jobs exist; showing the first 50." in html
    assert "Showing the first 100 decisions; more are recorded." in html
    assert "data-job-decisions-next" in html
    match = re.search(r'href="([^"]+\?decisions_cursor=[^"]+)"', html)
    assert match is not None, html

    next_html = await _get_page(app, match.group(1))
    assert "data-job-decisions-first" in next_html
    assert "data-job-decisions-next" not in next_html
    assert 'data-job-decision="route.choice"' in next_html

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        bad = await client.get(f"/jobs/{root_id}", params={"decisions_cursor": "not-a-cursor"})
        in_range_offset = await client.get(
            f"/jobs/{root_id}",
            params={"decisions_cursor": "2000-01-01T05:30:00+05:30|1"},
        )
    assert bad.status_code == 400
    assert in_range_offset.status_code == 200


@pytest.mark.integration
@pytest.mark.parametrize(
    "overflow_timestamp",
    ["0001-01-01T00:00:00+05:30", "9999-12-31T23:59:59-05:00"],
    ids=["utc-underflow", "utc-overflow"],
)
async def test_job_detail_rejects_decision_cursor_overflowing_utc(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    overflow_timestamp: str,
) -> None:
    """The admin job detail route answers 400 for an aware decision cursor
    whose offset overflows UTC normalization, instead of failing in SQL."""
    schema = module_pg_schema.schema_name
    job_id = new_uuid()
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".jobs (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                attempt, created_at, finished_at)
            VALUES ($1, 'sub_job', 'default', '{{}}'::jsonb, 3, 'transient',
                'succeeded', 1, now(), now())""",
        job_id,
    )
    app = admin_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(
            f"/jobs/{job_id}",
            params={"decisions_cursor": f"{overflow_timestamp}|1"},
        )
    assert response.status_code == 400
    assert "decision cursor" in response.text


async def test_job_detail_handler_forwards_decisions_possibly_pruned(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The live job_detail route renders the retention warning when event
    retention may have removed earlier decisions for the job."""
    schema = module_pg_schema.schema_name
    job_id = new_uuid()
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".jobs (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                attempt, created_at, finished_at)
            VALUES ($1, 'pruned_job', 'default', '{{}}'::jsonb, 3, 'transient',
                'succeeded', 1, now(), now())""",
        job_id,
    )
    app = admin_app(module_pg_pool, schema)

    before_html = await _get_page(app, f"/jobs/{job_id}")
    assert "Earlier decisions may have been pruned by event retention." not in before_html
    assert "No decisions recorded." in before_html
    assert 'text-slate-600 dark:text-slate-400">No decisions recorded.' in before_html

    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".job_events_prune_state '
        "(singleton, pruned_through_id, updated_at) "
        "VALUES (true, 1, now() + interval '1 minute') "
        "ON CONFLICT (singleton) DO UPDATE "
        "SET pruned_through_id = EXCLUDED.pruned_through_id, "
        "    updated_at = EXCLUDED.updated_at"
    )
    after_html = await _get_page(app, f"/jobs/{job_id}")
    assert "Earlier decisions may have been pruned by event retention." in after_html
    assert "No decisions remain in the retained event history." in after_html
    assert "No decisions recorded." not in after_html
