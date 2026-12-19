"""Behavioural tests for taskq.web.admin.history (history list + stats routes).

The module lives at ``history.py`` (no leading underscore), so it sits on
the admin factory's auto-discovery path ``create_router`` already walks
(the /history panel is registered by its own ``register()``, the routes
arrive with the router).

A configurable stub pool/connection drives the cursor-pagination and summary
branches that the default empty ``StubPool`` cannot reach, and the real-PostgreSQL
sections seed through the module's own fixtures so the exact filter, the metrics
bar, the facet, the page turns, the recent-window summary and the bounded reads
are verified against the UNION of both tables and the real FastAPI router.
"""

import asyncio
import json
import re
import time
from collections import Counter
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from html.parser import HTMLParser
from typing import Any
from urllib.parse import quote, urlencode
from uuid import UUID

import asyncpg
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

# ruff: noqa: S608  # Why: every schema interpolation below is a fixture-derived
# test identifier, and every value is $-bound (the same rule the other real-PG
# admin suites carry).
from fastapi import FastAPI  # Why: importorskip guard must precede.
from fastapi.testclient import TestClient

from taskq._ids import new_uuid
from taskq.testing.fixtures import ModulePgSchema
from taskq.web.admin import create_router, setup_admin_state
from taskq.web.admin import history as history_module
from taskq.web.admin._constants import (
    _ALL_STATUSES,  # pyright: ignore[reportPrivateUsage]  # Why: the status cards are rendered from the shared closed set, so a count assertion reads the same set the page does.
    _PAGE_SIZE,  # pyright: ignore[reportPrivateUsage]  # Why: the seed is one page over the production page size, so a page turn is exercised rather than asserted twice.
)
from taskq.web.admin.history import (
    _CURSOR_NULL_SENTINEL,
    _ERROR_CLASS_FACET_LIMIT,  # pyright: ignore[reportPrivateUsage]  # Why: the facet's documented bound is the contract the page must hold to.
    _SUMMARY_WINDOW,  # pyright: ignore[reportPrivateUsage]  # Why: the boundary rows are built from the window the page counts.
    _compute_success_rate,
    _ErrorClassFacetMemo,  # pyright: ignore[reportPrivateUsage]  # Why: the memo's window, key and bound are the behaviours under test.
)

from . import ServedPage, StubRecord, StubTransaction, _StubPool, bounded
from ._fixtures import admin_app, admin_client

# ── Configurable stub pool/connection ───────────────────────────────────


pytestmark = [pytest.mark.fastapi]


class _FetchConn:
    """Connection returning preset ``fetch`` results in call order.

    Reads arrive through the bounded-read contract, so every statement opens
    its own ``READ ONLY`` transaction prefixed by a transaction-local
    ``statement_timeout``. The double accepts that setup and records each
    transaction's flags.
    """

    def __init__(self, fetch_results: list[list[StubRecord]]) -> None:
        self._results: list[list[StubRecord]] = list(fetch_results)
        self.transactions: list[StubTransaction] = []

    def transaction(
        self, *, readonly: bool = False, isolation: str | None = None, **_kwargs: object
    ) -> StubTransaction:
        transaction = StubTransaction(readonly=readonly, isolation=isolation)
        self.transactions.append(transaction)
        return transaction

    async def fetch(self, query: str, *args: object) -> list[StubRecord]:
        if self._results:
            return self._results.pop(0)
        return []

    async def fetchrow(self, query: str, *args: object) -> StubRecord | None:
        return None

    async def execute(self, query: str, *args: object) -> str:
        return ""


class _FetchAcquireCtx:
    def __init__(self, conn: _FetchConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _FetchConn:
        return self._conn

    async def __aexit__(self, *args: object) -> None:
        pass


class _FetchPool:
    """Minimal pool duck type yielding a single configurable connection."""

    def __init__(self, conn: _FetchConn) -> None:
        self._conn = conn

    def acquire(self, *, timeout: float | None = None) -> _FetchAcquireCtx:
        return _FetchAcquireCtx(self._conn)


def _build_history_app(pool: object, monkeypatch: pytest.MonkeyPatch) -> TestClient:
    """Build a TestClient with the admin router (history auto-discovered)."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    return TestClient(app)


def _history_job_row(
    *,
    job_id: UUID | None = None,
    status: str = "succeeded",
    finished_at: datetime | None = None,
    attempt: int = 1,
    max_attempts: int = 3,
    retry_kind: str = "transient",
) -> StubRecord:
    return StubRecord(
        id=job_id or new_uuid(),
        actor="send_email",
        queue="default",
        status=status,
        finished_at=finished_at,
        created_at=datetime(2025, 1, 1, tzinfo=UTC),
        started_at=datetime(2025, 1, 1, tzinfo=UTC),
        duration_ms=1500.0,
        attempt=attempt,
        max_attempts=max_attempts,
        retry_kind=retry_kind,
        is_archived=True,
        status_priority=1,
    )


def _summary_window_rows(status: str, count: int) -> list[StubRecord]:
    """*count* matching rows of one status, as the recent-window summary answers them.

    The summary read returns the recent rows themselves (one per matching job,
    in the page's own order), never per-status counts: that is what lets the
    page count the same first 1,000 rows the table serves.
    """
    return [
        StubRecord(status=status, finished_at=None, created_at=None, id=None) for _ in range(count)
    ]


# ── Route discovery ─────────────────────────────────────────────────────


def test_history_routes_registered_via_discovery(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """create_router auto-discovers history.py and attaches /history + /api/history/stats."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    route_paths = [getattr(r, "path", None) for r in bundle.router.routes]  # pyright: ignore[reportUnknownVariableType]  # Why: APIRouter.routes is not fully typed.
    assert "/history" in route_paths  # pyright: ignore[reportUnknownMemberType]
    assert "/api/history/stats" in route_paths  # pyright: ignore[reportUnknownMemberType]


# ── GET /history: empty state ───────────────────────────────────────────


def test_history_page_returns_html(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """GET /history returns 200 with text/html content type."""
    client = _build_history_app(_StubPool(), monkeypatch)
    response = client.get("/history")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert "text/html" in response.headers.get("content-type", "")  # pyright: ignore[reportUnknownMemberType]
    assert "No jobs found" in response.text  # pyright: ignore[reportUnknownMemberType]


# ── GET /history: status filtering ──────────────────────────────────────


def test_history_status_filter_succeeded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GET /history?status=succeeded returns 200."""
    client = _build_history_app(_StubPool(), monkeypatch)
    response = client.get("/history?status=succeeded")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]


def test_history_multiple_status_filters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Multiple status= params are accepted and return 200."""
    client = _build_history_app(_StubPool(), monkeypatch)
    response = client.get("/history?status=succeeded&status=failed")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]


def test_history_invalid_status_returns_400(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Invalid ?status= value returns HTTP 400."""
    client = _build_history_app(_StubPool(), monkeypatch)
    response = client.get("/history?status=bogus_status")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 400  # pyright: ignore[reportUnknownMemberType]


# ── GET /history: the filter controls ─────────────────────────────────────
#
# The status filter is the shared strict-CSP combobox /jobs renders too: one
# macro, one component. Its options and starting selection are the page's own
# inert config island (the component's only source), the submitted statuses
# are the hidden inputs bound to that selection (never the dropdown's
# checkboxes as well), and a JS-disabled browser keeps a label-bound native
# multi-select with the server's selection already in place. The page also
# declares no refresh transport: a meta refresh would wipe typed filter text
# and close the dropdown mid-selection.


def _history_page(make_app: Callable[..., Any], *, query: str = "") -> tuple[str, dict[str, str]]:
    """The rendered /history page and its inert JSON islands."""
    response = make_app().get(f"/history{query}")
    assert response.status_code == 200, response.text[:400]
    page = ServedPage()
    page.feed(response.text)
    page.close()
    return response.text, page.islands


def test_history_serves_the_shared_status_combobox_without_a_meta_refresh(
    make_app: Callable[..., Any],
) -> None:
    """The page renders the shared combobox and its config island, loads the
    script that drives it, and ships no meta refresh to interrupt it."""
    html, islands = _history_page(make_app)

    assert 'http-equiv="refresh"' not in html, (
        "a refresh every poll interval wipes the operator's filter text and "
        "closes the status dropdown mid-selection"
    )
    assert "/static/admin.js" in html, "the combobox needs the script that registers it"
    assert 'x-data="statusCombobox"' in html
    assert '@keydown.escape="closeOnEscape"' in html
    assert 'x-ref="trigger"' in html

    config = json.loads(islands["taskq-status-combobox-config"])
    assert config["allStatuses"] == sorted(
        [
            "abandoned",
            "cancelled",
            "crashed",
            "failed",
            "pending",
            "running",
            "scheduled",
            "succeeded",
        ]
    )
    # The unfiltered page selects the five terminal statuses it lists.
    assert config["selectedStatuses"] == [
        "abandoned",
        "cancelled",
        "crashed",
        "failed",
        "succeeded",
    ]
    assert "taskq-job-config" not in islands, (
        "/history renders no job table, so it must not carry the jobs page's config"
    )


def test_history_submits_each_selected_status_exactly_once(
    make_app: Callable[..., Any],
) -> None:
    """The enhanced combobox submits through hidden inputs; its checkboxes
    carry no ``name`` that would double each value. The native select is inside
    ``noscript``, so it is not a successful control when scripting is on."""
    html, _ = _history_page(make_app, query="?status=failed&status=running")

    assert '<template x-for="option in submittedOptions" :key="option.name">' in html
    status_inputs = re.findall(r'<input[^>]*\bname="status"[^>]*>', html)
    assert status_inputs, "the combobox must submit the operator's selection"
    for tag in status_inputs:
        assert 'type="hidden"' in tag, tag
        assert ':value="option.name"' in tag, tag
    status_selects = re.findall(r'<select[^>]*\bname="status"[^>]*>', html)
    assert len(status_selects) == 1, status_selects


def test_history_keeps_a_label_bound_native_select_for_a_js_disabled_browser(
    make_app: Callable[..., Any],
) -> None:
    """The no-JS fallback is a real multi-select the status filter can still be
    used from: a label that owns it by id, every status offered, and the
    operator's selection already marked."""
    html, _ = _history_page(make_app, query="?status=failed&status=running")

    assert '<label for="history-filter-status"' in html
    select = re.search(
        r'<select id="history-filter-status" name="status" multiple.*?</select>', html, re.S
    )
    assert select is not None, "the page must keep a native status filter without JavaScript"
    options = re.findall(r'<option value="([a-z]+)"( selected)?>', select.group(0))
    assert [name for name, _ in options] == [
        "abandoned",
        "cancelled",
        "crashed",
        "failed",
        "pending",
        "running",
        "scheduled",
        "succeeded",
    ]
    assert [name for name, selected in options if selected] == ["failed", "running"]


# ── GET /history: actor/queue filters (empty-string normalization) ──────


def test_history_empty_string_filters_normalized_to_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Empty-string actor/queue/cursor params are normalized to None (200)."""
    client = _build_history_app(_StubPool(), monkeypatch)
    response = client.get("/history?actor=&queue=")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]


def test_history_actor_and_queue_filters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """actor= and queue= filter params are accepted and return 200."""
    client = _build_history_app(_StubPool(), monkeypatch)
    response = client.get("/history?actor=send_email&queue=default")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]


def test_history_nul_in_text_filters_returns_400(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A %00 in the actor/queue filter is a clean 400, not an asyncpg 22021 500.

    Both are bound as text parameters ($2/$3) by the history SQL - the
    same driver-level NUL class the jobs list filters guard against.
    """
    client = _build_history_app(_StubPool(), monkeypatch)
    for param in ("actor", "queue"):
        response = client.get(f"/history?{param}=bad%00name")  # pyright: ignore[reportUnknownMemberType]
        assert response.status_code == 400, (param, response.status_code)  # pyright: ignore[reportUnknownMemberType]


# ── GET /history: cursor validation (400 cases) ─────────────────────────


def test_history_partial_cursor_at_only_returns_400(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only cursor_at provided (without cursor_id) returns HTTP 400."""
    client = _build_history_app(_StubPool(), monkeypatch)
    response = client.get("/history?cursor_at=2025-01-01T00:00:00")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 400  # pyright: ignore[reportUnknownMemberType]


def test_history_partial_cursor_id_only_returns_400(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only cursor_id provided (without cursor_at) returns HTTP 400."""
    client = _build_history_app(_StubPool(), monkeypatch)
    response = client.get(  # pyright: ignore[reportUnknownMemberType]
        "/history?cursor_id=00000000-0000-0000-0000-000000000000"
    )
    assert response.status_code == 400  # pyright: ignore[reportUnknownMemberType]


def test_history_invalid_cursor_at_returns_400(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Non-ISO8601 cursor_at returns HTTP 400."""
    client = _build_history_app(_StubPool(), monkeypatch)
    response = client.get(  # pyright: ignore[reportUnknownMemberType]
        "/history?cursor_at=not-a-date&cursor_id=00000000-0000-0000-0000-000000000000"
    )
    assert response.status_code == 400  # pyright: ignore[reportUnknownMemberType]


def test_history_invalid_cursor_created_returns_400(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A malformed created_at half of the three-part cursor is a clean 400."""
    client = _build_history_app(_StubPool(), monkeypatch)
    response = client.get(  # pyright: ignore[reportUnknownMemberType]
        "/history?cursor_at=2025-01-01T00:00:00Z"
        "&cursor_created=not-a-date"
        "&cursor_id=00000000-0000-0000-0000-000000000000"
    )
    assert response.status_code == 400  # pyright: ignore[reportUnknownMemberType]
    assert "cursor_created" in response.text  # pyright: ignore[reportUnknownMemberType]


def test_history_invalid_cursor_id_returns_400(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Non-UUID cursor_id returns HTTP 400."""
    client = _build_history_app(_StubPool(), monkeypatch)
    response = client.get(  # pyright: ignore[reportUnknownMemberType]
        "/history?cursor_at=2025-01-01T00:00:00&cursor_id=not-a-uuid"
    )
    assert response.status_code == 400  # pyright: ignore[reportUnknownMemberType]


@pytest.mark.parametrize(
    ("cursor_at", "cursor_created"),
    [
        ("   ", "2025-01-01T00:00:00Z"),
        ("2025-01-01T00:00:00Z", "   "),
    ],
    ids=["whitespace-cursor_at", "whitespace-cursor_created"],
)
def test_history_whitespace_only_cursor_timestamp_returns_400_not_page_one(
    monkeypatch: pytest.MonkeyPatch, cursor_at: str, cursor_created: str
) -> None:
    """A whitespace-only cursor timestamp (cursor halves otherwise valid)
    is a clean 400, never a silent page-1 reset.

    parse_time_filter reads blank/whitespace as "absent"; a cursor half the
    pairing check just accepted is never absent, so falling through would
    drop the seam and serve the first page as if the operator had asked for
    it (queues.py's cursor branch carries the same guard).
    """
    client = _build_history_app(_StubPool(), monkeypatch)
    response = client.get(  # pyright: ignore[reportUnknownMemberType]
        f"/history?cursor_at={quote(cursor_at)}"
        f"&cursor_created={quote(cursor_created)}"
        "&cursor_id=00000000-0000-0000-0000-000000000000"
    )
    assert response.status_code == 400  # pyright: ignore[reportUnknownMemberType]
    assert "not a valid ISO 8601 timestamp" in response.text  # pyright: ignore[reportUnknownMemberType]


def test_history_empty_cursor_params_normalized_to_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Empty-string cursor params are normalized to None → first page (200)."""
    client = _build_history_app(_StubPool(), monkeypatch)
    response = client.get("/history?cursor_at=&cursor_id=")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]


# ── GET /history: valid cursor (cursor-path SQL) ────────────────────────


def test_history_valid_cursor_returns_200(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A valid cursor_at/cursor_created/cursor_id triple selects the cursor
    SQL path (200)."""
    conn = _FetchConn(fetch_results=[[], []])
    client = _build_history_app(_FetchPool(conn), monkeypatch)
    response = client.get(  # pyright: ignore[reportUnknownMemberType]
        "/history?cursor_at=2025-01-01T00:00:00"
        "&cursor_created=2025-01-01T00:00:00"
        "&cursor_id=00000000-0000-0000-0000-000000000001"
    )
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]


def test_history_null_sentinel_cursor_returns_200(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The __NULL__ sentinel cursor_at maps to far-future timestamp (200)."""
    conn = _FetchConn(fetch_results=[[], []])
    client = _build_history_app(_FetchPool(conn), monkeypatch)
    response = client.get(  # pyright: ignore[reportUnknownMemberType]
        f"/history?cursor_at={_CURSOR_NULL_SENTINEL}"
        "&cursor_created=2025-01-01T00:00:00"
        "&cursor_id=00000000-0000-0000-0000-000000000002"
    )
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]


def test_history_partial_cursor_missing_created_returns_400(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cursor carrying cursor_at/cursor_id but not cursor_created is partial.

    The seam predicate compares all three keys of the walk's sort tuple; a
    two-key cursor cannot describe a page boundary (the missing created_at
    key would re-admit rows the ordering places before the seam), so it
    gets the same clean 400 the page's other partial cursors get -- never
    a silently wrong page.
    """
    conn = _FetchConn(fetch_results=[[], []])
    client = _build_history_app(_FetchPool(conn), monkeypatch)
    response = client.get(  # pyright: ignore[reportUnknownMemberType]
        "/history?cursor_at=2025-01-01T00:00:00&cursor_id=00000000-0000-0000-0000-000000000001"
    )
    assert response.status_code == 400  # pyright: ignore[reportUnknownMemberType]


# ── GET /history: pagination (has_next + next cursor) ───────────────────


def test_history_pagination_has_next_when_over_page_size(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """More rows than _PAGE_SIZE sets has_next and renders a next-page link."""
    from taskq.web.admin._constants import (
        _PAGE_SIZE,  # pyright: ignore[reportPrivateUsage]  # Why: need the page size to build exactly one-over rows.
    )

    rows = [
        _history_job_row(
            job_id=UUID(f"00000000-0000-0000-0000-{i:012d}"),
            finished_at=datetime(2025, 1, 1, 12, 0, 0, tzinfo=UTC),
        )
        for i in range(_PAGE_SIZE + 1)
    ]
    summary = _summary_window_rows("succeeded", _PAGE_SIZE + 1)
    conn = _FetchConn(fetch_results=[rows, summary])
    client = _build_history_app(_FetchPool(conn), monkeypatch)
    response = client.get("/history?status=succeeded")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    text = response.text  # pyright: ignore[reportUnknownMemberType]
    assert "Next page" in text
    # Next cursor id is the last *displayed* row (index _PAGE_SIZE - 1).
    assert "00000000-0000-0000-0000-000000000049" in text


def test_history_no_next_link_when_page_not_full(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fewer rows than _PAGE_SIZE omits the next-page link."""
    rows = [_history_job_row() for _ in range(3)]
    summary = _summary_window_rows("succeeded", 3)
    conn = _FetchConn(fetch_results=[rows, summary])
    client = _build_history_app(_FetchPool(conn), monkeypatch)
    response = client.get("/history?status=succeeded")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert "Next page" not in response.text  # pyright: ignore[reportUnknownMemberType]


def test_history_next_cursor_uses_null_sentinel_for_null_finished_at(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A last-displayed row with null finished_at yields the __NULL__ cursor."""
    from taskq.web.admin._constants import (
        _PAGE_SIZE,  # pyright: ignore[reportPrivateUsage]  # Why: need page size to place a null-finished row as the last displayed row.
    )

    rows = [
        _history_job_row(
            job_id=UUID(f"00000000-0000-0000-0000-{i:012d}"),
            finished_at=datetime(2025, 1, 1, 12, 0, 0, tzinfo=UTC),
        )
        for i in range(_PAGE_SIZE - 1)
    ]
    # The last *displayed* row (index _PAGE_SIZE - 1) has no finished_at so the
    # next cursor uses the __NULL__ sentinel.
    rows.append(
        _history_job_row(
            job_id=UUID("00000000-0000-0000-0000-000000000049"),
            finished_at=None,
        )
    )
    # One extra row pushes us over the page size so has_next is True.
    rows.append(
        _history_job_row(
            job_id=UUID("00000000-0000-0000-0000-000000000050"),
            finished_at=datetime(2025, 1, 1, 11, 0, 0, tzinfo=UTC),
        )
    )
    summary = _summary_window_rows("succeeded", _PAGE_SIZE + 1)
    conn = _FetchConn(fetch_results=[rows, summary])
    client = _build_history_app(_FetchPool(conn), monkeypatch)
    response = client.get("/history?status=succeeded")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    text = response.text  # pyright: ignore[reportUnknownMemberType]
    assert "Next page" in text
    assert _CURSOR_NULL_SENTINEL in text


# ── GET /history: the recent-window summary's cap ──────────────────────


def test_history_summary_counts_the_window_and_says_so_when_it_is_cut(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """1,001 matching rows render the capped total, the scope label, and the
    status cards computed over the first 1,000 rows only."""
    from taskq.web.admin.history import (
        _SUMMARY_LIMIT,  # pyright: ignore[reportPrivateUsage]  # Why: the sentinel row count is what the cap detects.
    )

    summary = _summary_window_rows("succeeded", _SUMMARY_LIMIT)
    conn = _FetchConn(fetch_results=[[], summary])
    client = _build_history_app(_FetchPool(conn), monkeypatch)
    response = client.get("/history")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    text = response.text  # pyright: ignore[reportUnknownMemberType]
    assert "1,000+" in text
    assert "Latest 1,000 matching jobs (history order)" in text
    assert "Success rate (latest 1,000)" in text
    assert "finished jobs" not in text


def test_history_summary_is_exact_when_nothing_was_cut(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A result set inside the window renders exact counts and no capped caveat."""
    summary = [*_summary_window_rows("succeeded", 7), *_summary_window_rows("failed", 3)]
    conn = _FetchConn(fetch_results=[[], summary])
    client = _build_history_app(_FetchPool(conn), monkeypatch)
    response = client.get("/history")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    text = response.text  # pyright: ignore[reportUnknownMemberType]
    assert '<dd class="text-lg font-semibold tabular-nums">10</dd>' in text
    assert "1,000+" not in text
    assert "Latest 1,000 matching jobs" not in text
    assert "Success Rate" in text


# ── GET /api/history/stats ──────────────────────────────────────────────


def test_history_stats_returns_json(monkeypatch: pytest.MonkeyPatch) -> None:
    """GET /api/history/stats returns 200 with application/json."""
    client = _build_history_app(_StubPool(), monkeypatch)
    response = client.get("/api/history/stats")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert "application/json" in response.headers.get("content-type", "")  # pyright: ignore[reportUnknownMemberType]
    body = response.json()  # pyright: ignore[reportUnknownMemberType]
    assert body == {"actors": []}


@pytest.mark.asyncio
async def test_history_stats_uses_orjson_response_class(stub_pool: _StubPool) -> None:
    """The stats endpoint renders through taskq._json (orjson), not stdlib json.

    Drives the discovered endpoint directly so the returned Response object
    can be checked: it must be the shared orjson JSONResponse subclass, with
    unchanged 200/application-json semantics and a body equal to the orjson
    render of the payload.
    """
    from fastapi.routing import APIRoute

    from taskq.client._taskq import orjson_response_class

    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    endpoint = next(
        route.endpoint
        for route in bundle.router.routes
        if isinstance(route, APIRoute) and route.path == "/api/history/stats"
    )

    # window=None is the documented default (all time); the direct drive
    # bypasses FastAPI's query-string resolution, so the default is
    # passed explicitly rather than left to a Query object.
    resp = await endpoint(pool=stub_pool, schema="taskq", window=None)

    assert isinstance(resp, orjson_response_class())
    assert resp.status_code == 200
    assert resp.headers["content-type"] == "application/json"
    assert resp.body == orjson_response_class()({"actors": []}).body


def test_history_stats_returns_actor_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    """GET /api/history/stats returns actor metric rows from the backend."""
    stats_rows = [
        StubRecord(
            actor="send_email",
            queue="default",
            total=10,
            succeeded=8,
            failed=2,
            cancelled=0,
            crashed=0,
            abandoned=0,
            avg_duration_ms=100,
            p50_duration_ms=90,
            p95_duration_ms=200,
        )
    ]
    conn = _FetchConn(fetch_results=[stats_rows])
    client = _build_history_app(_FetchPool(conn), monkeypatch)
    response = client.get("/api/history/stats")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    body = response.json()  # pyright: ignore[reportUnknownMemberType]
    actors = body["actors"]  # pyright: ignore[reportUnknownMemberType]
    assert len(actors) == 1  # pyright: ignore[reportUnknownMemberType]
    assert actors[0]["actor"] == "send_email"  # pyright: ignore[reportUnknownMemberType]
    assert actors[0]["total"] == 10  # pyright: ignore[reportUnknownMemberType]


# ── _compute_success_rate unit tests ────────────────────────────────────


class TestComputeSuccessRate:
    def test_mixed_terminal(self) -> None:
        assert _compute_success_rate({"succeeded": 8, "failed": 2}) == 80.0

    def test_no_terminal_returns_none(self) -> None:
        assert _compute_success_rate({}) is None

    def test_zero_terminal_returns_none(self) -> None:
        assert _compute_success_rate({"succeeded": 0, "failed": 0}) is None

    def test_all_succeeded(self) -> None:
        assert _compute_success_rate({"succeeded": 5, "failed": 0, "crashed": 0}) == 100.0

    def test_only_failed(self) -> None:
        assert _compute_success_rate({"failed": 10}) == 0.0

    def test_ignores_non_terminal_statuses(self) -> None:
        # pending is not terminal, so only succeeded counts in the denominator.
        assert _compute_success_rate({"pending": 5, "succeeded": 5}) == 100.0

    def test_excludes_cancelled_jobs_from_the_denominator(self) -> None:
        assert _compute_success_rate({"succeeded": 5, "cancelled": 5}) == 100.0
        assert _compute_success_rate({"cancelled": 5}) is None

    def test_includes_crashed_and_abandoned(self) -> None:
        result = _compute_success_rate({"succeeded": 5, "crashed": 2, "abandoned": 3})
        assert result == 50.0


# ── GET /history: the attempt cell marks an inert ceiling ─────────────


def test_history_marks_max_attempts_inert_for_indefinite_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An indefinite-kind row ignores max_attempts entirely (retries.md §2):
    the stored ceiling is inert, so the /history Attempt cell renders the
    shared ``attempt_budget`` marker - the real attempt count with the
    ceiling shown as inert - exactly as /jobs and /jobs/{id} already do.
    A row can legitimately sit at attempt 168 over a stored 3, and
    "168/3" reads as a lie about what is enforced."""
    rows = [
        _history_job_row(
            status="failed",
            finished_at=datetime(2025, 1, 1, 12, 0, 0, tzinfo=UTC),
            attempt=168,
            retry_kind="indefinite",
        )
    ]
    summary = _summary_window_rows("failed", 1)
    conn = _FetchConn(fetch_results=[rows, summary])
    client = _build_history_app(_FetchPool(conn), monkeypatch)

    response = client.get("/history?status=failed")  # pyright: ignore[reportUnknownMemberType]

    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    text = response.text  # pyright: ignore[reportUnknownMemberType]
    assert "168 / — (indefinite)" in text, (
        "the inert ceiling must render as — (indefinite), keeping the real attempt count visible"
    )
    assert "168/3" not in text, (
        "rendering the stored max_attempts as-is advertises a budget the job is not enforcing"
    )


def test_history_renders_the_ceiling_for_bounded_kinds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The control: a bounded retry_kind renders the real ceiling."""
    rows = [
        _history_job_row(
            status="failed",
            finished_at=datetime(2025, 1, 1, 12, 0, 0, tzinfo=UTC),
            attempt=2,
            retry_kind="transient",
        )
    ]
    summary = _summary_window_rows("failed", 1)
    conn = _FetchConn(fetch_results=[rows, summary])
    client = _build_history_app(_FetchPool(conn), monkeypatch)

    response = client.get("/history?status=failed")  # pyright: ignore[reportUnknownMemberType]

    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    text = response.text  # pyright: ignore[reportUnknownMemberType]
    assert "2 / 3" in text
    assert "— (indefinite)" not in text


def test_history_queries_select_retry_kind() -> None:
    """The marker needs retry_kind selected: a column the query never
    fetches can never be rendered (the jobs-list pin's shape)."""
    from taskq.web.admin.history import _SELECT_COLS, _SELECT_COLS_LIVE

    for name, cols in (("_SELECT_COLS", _SELECT_COLS), ("_SELECT_COLS_LIVE", _SELECT_COLS_LIVE)):
        assert "retry_kind" in cols.lower(), (
            f"{name} must select retry_kind so the history Attempt cell can "
            "mark an indefinite row's ceiling inert"
        )


# ── error_class triage: exact filter, Error badge, facet & page turns ────
#
# The history page unions the live terminal rows with the archived ones, so a
# filter has to reach BOTH branches and the summary metrics that describe them.
# These tests seed real PostgreSQL through the module's own fixtures and read
# the page the way an operator does: the table's headings and cells, the filter
# form's submitted values, the metric cards, and the links a page turn travels.

_FILTERED_CLASS = "ValueError"
_ERROR_CLASS_BASE = datetime(2026, 9, 20, 12, 0, tzinfo=UTC)


def _squash(text: list[str]) -> str:
    return " ".join("".join(text).split())


class _HistoryPage(HTMLParser):
    """The history page's observable render.

    A row's cells are keyed by their column HEADING, so inserting a column
    cannot silently move an assertion onto a neighbouring cell, and each row
    keeps the job id its ID cell links to.
    """

    def __init__(self) -> None:
        super().__init__()
        self.headings: list[str] = []
        self.rows: list[dict[str, str]] = []
        self.hrefs: list[str] = []
        self.filter_values: dict[str, str] = {}
        self.filter_input_ids: dict[str, str] = {}
        self.filter_lists: dict[str, str] = {}
        self.filter_maxlengths: dict[str, str] = {}
        self.label_targets: set[str] = set()
        self.facet_options: list[str] = []
        self.metrics: dict[str, str] = {}
        self._in_filters = False
        self._in_facet = False
        self._text: list[str] = []
        self._cells: list[str] = []
        self._row_id: str | None = None
        self._dt: str | None = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attributes = dict(attrs)
        if tag == "form":
            self._in_filters = (attributes.get("action") or "").endswith("/history")
        elif tag == "label" and self._in_filters:
            target = attributes.get("for")
            if target is not None:
                self.label_targets.add(target)
        elif tag == "input" and self._in_filters:
            name = attributes.get("name")
            if name is not None:
                self.filter_values[name] = attributes.get("value") or ""
                self.filter_input_ids[name] = attributes.get("id") or ""
                self.filter_lists[name] = attributes.get("list") or ""
                self.filter_maxlengths[name] = attributes.get("maxlength") or ""
        elif tag == "datalist":
            self._in_facet = attributes.get("id") == "history-error-class-options"
        elif tag == "option" and self._in_facet:
            self.facet_options.append(attributes.get("value") or "")
        elif tag == "a":
            href = attributes.get("href")
            if href is not None:
                self.hrefs.append(href)
                if "/jobs/" in href:
                    self._row_id = href.rsplit("/", 1)[-1]
        elif tag in ("th", "td", "dt", "dd"):
            self._text = []
        elif tag == "tr":
            self._cells = []
            self._row_id = None

    def handle_data(self, data: str) -> None:
        self._text.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag == "form":
            self._in_filters = False
        elif tag == "datalist":
            self._in_facet = False
        elif tag == "th":
            self.headings.append(_squash(self._text))
        elif tag == "td":
            self._cells.append(_squash(self._text))
        elif tag == "dt":
            self._dt = _squash(self._text)
        elif tag == "dd" and self._dt is not None:
            self.metrics[self._dt] = _squash(self._text)
        elif tag == "tr" and self._cells:
            row = dict(zip(self.headings, self._cells, strict=False))
            row["__id__"] = self._row_id or ""
            self.rows.append(row)

    @property
    def row_ids(self) -> list[str]:
        return [row["__id__"] for row in self.rows]

    def cell(self, job_id: str, heading: str) -> str:
        for row in self.rows:
            if row["__id__"] == job_id:
                return row[heading]
        raise AssertionError(f"row {job_id} is not on the page: {self.row_ids}")

    def turn_href(self, direction: str) -> str:
        """The rendered page-turn href in *direction*."""
        marker = f"cursor_dir={direction}"
        if direction == "next":
            # The Next link is the forward walk's default, so it carries no
            # cursor_dir; it is identified by the cursor it forwards.
            candidates = [
                href for href in self.hrefs if "cursor_at=" in href and marker not in href
            ]
        else:
            candidates = [href for href in self.hrefs if marker in href]
        assert len(candidates) == 1, f"expected exactly one {direction} link, got {candidates}"
        return candidates[0]


def _read_history_page(html: str) -> _HistoryPage:
    page = _HistoryPage()
    page.feed(html)
    return page


@dataclass(frozen=True)
class _SeededJob:
    job_id: UUID
    status: str
    error_class: str | None
    finished_at: datetime
    archived: bool
    actor: str = "send_email"
    queue: str = "default"


def _history_seed_plan() -> list[_SeededJob]:
    """The corpus, one page over the page size so a page turn is exercised.

    51 rows carry the filtered class across BOTH tables; the rest are the
    decoys an inexact or dropped filter would serve instead of the tail: a
    class that merely CONTAINS the filter, another class, rows with no class,
    and succeeded rows the filtered success rate must not count.
    """
    plan: list[_SeededJob] = []

    def add(count: int, *, status: str, error_class: str | None, archived: bool) -> None:
        for _ in range(count):
            plan.append(
                _SeededJob(
                    new_uuid(),
                    status,
                    error_class,
                    _ERROR_CLASS_BASE + timedelta(minutes=len(plan)),
                    archived,
                )
            )

    add(_PAGE_SIZE + 1 - 3, status="failed", error_class=_FILTERED_CLASS, archived=True)
    add(3, status="failed", error_class=_FILTERED_CLASS, archived=False)
    # The substring decoys sit in BOTH tables: a branch whose predicate
    # degrades to ILIKE serves its own decoys, so one branch's exactness
    # cannot hide behind the other's.
    add(2, status="failed", error_class="ValueErrorInHandler", archived=True)
    add(2, status="failed", error_class="ValueErrorInHandler", archived=False)
    add(2, status="failed", error_class="TimeoutError", archived=True)
    add(2, status="failed", error_class="TimeoutError", archived=False)
    add(2, status="succeeded", error_class="DatabaseError", archived=True)
    add(1, status="succeeded", error_class=None, archived=False)
    add(1, status="cancelled", error_class=None, archived=True)
    add(1, status="failed", error_class=None, archived=True)
    return plan


async def _seed_history_jobs(conn: asyncpg.Connection, schema: str, plan: list[_SeededJob]) -> None:
    live = [job for job in plan if not job.archived]
    archived = [job for job in plan if job.archived]
    if live:
        await conn.executemany(
            f"""INSERT INTO "{schema}".jobs (
                    id, actor, queue, payload, max_attempts, retry_kind, status,
                    attempt, metadata, created_at, scheduled_at, started_at,
                    finished_at, error_class)
                VALUES ($1, $2, $3, '{{}}'::jsonb, 3, 'transient',
                    $4, 1, '{{}}'::jsonb, $5, $5, $5, $5, $6)""",
            [
                (
                    job.job_id,
                    job.actor,
                    job.queue,
                    job.status,
                    job.finished_at,
                    job.error_class,
                )
                for job in live
            ],
        )
    if archived:
        await conn.executemany(
            f"""INSERT INTO "{schema}".jobs_archive (
                    id, actor, queue, payload, max_attempts, retry_kind, status,
                    attempt, metadata, created_at, scheduled_at, started_at,
                    finished_at, archived_at, expire_at, error_class)
                VALUES ($1, $2, $3, '{{}}'::jsonb, 3, 'transient',
                    $4, 1, '{{}}'::jsonb, $5, $5, $5, $5, $6, $7, $8)""",
            [
                (
                    job.job_id,
                    job.actor,
                    job.queue,
                    job.status,
                    job.finished_at,
                    job.finished_at + timedelta(days=1),
                    job.finished_at + timedelta(days=365),
                    job.error_class,
                )
                for job in archived
            ],
        )


def _matching_ids(plan: list[_SeededJob], error_class: str = _FILTERED_CLASS) -> list[str]:
    """The filtered rows in the page's own order (newest finish first)."""
    matching = sorted(
        (job for job in plan if job.error_class == error_class),
        key=lambda job: (job.finished_at, job.job_id),
        reverse=True,
    )
    return [str(job.job_id) for job in matching]


async def _get_history(app: FastAPI, path: str) -> str:
    async with admin_client(app) as client:
        response = await client.get(path)
    assert response.status_code == 200, f"{path} -> {response.status_code}: {response.text[:400]}"
    return response.text


async def test_history_filters_an_exact_error_class_across_both_tables(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """An exact error_class filter returns exactly the rows carrying it, from
    the archive AND the live table, with its Error cell on every row.

    The substring-only class ("ValueErrorInHandler"), another class, and the
    rows carrying none are the decoys: an ILIKE or a dropped predicate serves
    them; exact equality must not. The Source column proves the filter reached
    both union branches rather than one of them.
    """
    schema = module_pg_schema.schema_name
    plan = _history_seed_plan()
    await _seed_history_jobs(clean_pg_conn, schema, plan)
    expected = _matching_ids(plan)

    page = _read_history_page(
        await _get_history(
            admin_app(module_pg_pool, schema), f"/history?error_class={_FILTERED_CLASS}"
        )
    )

    assert "Error" in page.headings
    decoys = {str(job.job_id) for job in plan if job.error_class != _FILTERED_CLASS}
    assert not decoys & set(page.row_ids), "a row outside the exact match reached the page"
    assert page.row_ids == expected[:_PAGE_SIZE]
    assert page.filter_values["error_class"] == _FILTERED_CLASS
    assert {page.cell(job_id, "Error") for job_id in page.row_ids} == {_FILTERED_CLASS}
    assert {page.cell(job_id, "Source") for job_id in page.row_ids} == {"live", "archived"}


async def test_history_summary_metrics_describe_the_filtered_set(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The metrics bar counts the filtered result set, not the table: the
    filter would otherwise read as a view of rows the operator never asked
    for, with a success rate inflated by the successes it excluded."""
    schema = module_pg_schema.schema_name
    plan = _history_seed_plan()
    await _seed_history_jobs(clean_pg_conn, schema, plan)
    app = admin_app(module_pg_pool, schema)

    filtered = _read_history_page(
        await _get_history(app, f"/history?error_class={_FILTERED_CLASS}")
    )
    assert filtered.metrics["Total"] == str(len(_matching_ids(plan)))
    assert filtered.metrics["failed"] == str(len(_matching_ids(plan)))
    assert filtered.metrics["Success Rate"] == "0.0%"
    assert "succeeded" not in filtered.metrics, "a filtered-out status must not be counted"

    unfiltered = _read_history_page(await _get_history(app, "/history"))
    assert unfiltered.metrics["Total"] == str(len(plan))
    assert unfiltered.metrics["succeeded"] == str(
        sum(1 for job in plan if job.status == "succeeded")
    )
    assert unfiltered.metrics["Success Rate"] != "0.0%"


async def test_history_page_turns_carry_the_filter_and_walk_every_row_once(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Both page turns carry status, actor, queue and error_class from one
    definition; the second page is the matching tail (no decoy, no repeat),
    and Previous returns to the same filtered first page."""
    schema = module_pg_schema.schema_name
    plan = _history_seed_plan()
    await _seed_history_jobs(clean_pg_conn, schema, plan)
    expected = _matching_ids(plan)
    app = admin_app(module_pg_pool, schema)

    page1 = _read_history_page(
        await _get_history(
            app,
            f"/history?status=failed&actor=send_email&queue=default&error_class={_FILTERED_CLASS}",
        )
    )
    assert page1.row_ids == expected[:_PAGE_SIZE]
    next_href = page1.turn_href("next")
    for filter_param in (
        "status=failed",
        "actor=send_email",
        "queue=default",
        f"error_class={_FILTERED_CLASS}",
    ):
        assert filter_param in next_href, next_href

    page2 = _read_history_page(await _get_history(app, next_href))
    assert page2.row_ids == expected[_PAGE_SIZE:]
    previous_href = page2.turn_href("prev")
    for filter_param in (
        "status=failed",
        "actor=send_email",
        "queue=default",
        f"error_class={_FILTERED_CLASS}",
    ):
        assert filter_param in previous_href, previous_href

    round_trip = _read_history_page(await _get_history(app, previous_href))
    assert round_trip.row_ids == expected[:_PAGE_SIZE]
    assert len(page1.row_ids + page2.row_ids) == len(set(page1.row_ids + page2.row_ids))


async def test_history_naive_cursor_timestamps_are_read_as_utc(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A well-formed ISO cursor without an explicit offset uses UTC, matching
    the admin's absolute-time filter contract, rather than shifting the real
    database seam and serving rows from the wrong page."""
    schema = module_pg_schema.schema_name
    plan = _history_seed_plan()
    await _seed_history_jobs(clean_pg_conn, schema, plan)
    ordered = sorted(
        (job for job in plan if job.error_class == _FILTERED_CLASS),
        key=lambda job: (job.finished_at, job.job_id),
        reverse=True,
    )
    seam = ordered[_PAGE_SIZE - 1]
    naive_seam = seam.finished_at.replace(tzinfo=None).isoformat()
    query = urlencode(
        {
            "error_class": _FILTERED_CLASS,
            "cursor_at": naive_seam,
            "cursor_created": naive_seam,
            "cursor_id": str(seam.job_id),
        }
    )

    page = _read_history_page(
        await _get_history(admin_app(module_pg_pool, schema), f"/history?{query}")
    )

    assert page.row_ids == [str(job.job_id) for job in ordered[_PAGE_SIZE:]]


async def test_history_row_without_an_error_class_renders_a_dash(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A row with no classifier shows the empty-value dash, not a blank cell
    or a badge whose missing value looks like a recorded error class."""
    schema = module_pg_schema.schema_name
    job = _SeededJob(new_uuid(), "succeeded", None, _ERROR_CLASS_BASE, False)
    await _seed_history_jobs(clean_pg_conn, schema, [job])

    page = _read_history_page(await _get_history(admin_app(module_pg_pool, schema), "/history"))

    assert page.cell(str(job.job_id), "Error") == "—"


async def test_history_error_class_facet_is_bounded_sorted_and_spans_both_tables(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The filter's suggestions are the recorded classes from both tables,
    sorted, deduplicated, NULL-free and capped at the documented bound, so a
    schema with many distinct labels cannot turn the page into a full DISTINCT."""
    schema = module_pg_schema.schema_name
    archive_classes = [f"Class{index:02d}" for index in range(40)]
    live_classes = [f"Class{index:02d}" for index in range(40, 55)]
    plan = [
        *(
            _SeededJob(new_uuid(), "failed", cls, _ERROR_CLASS_BASE + timedelta(minutes=i), True)
            for i, cls in enumerate(archive_classes)
        ),
        *(
            _SeededJob(
                new_uuid(),
                "failed",
                cls,
                _ERROR_CLASS_BASE + timedelta(minutes=100 + i),
                False,
            )
            for i, cls in enumerate(live_classes)
        ),
        _SeededJob(new_uuid(), "succeeded", None, _ERROR_CLASS_BASE + timedelta(minutes=200), True),
    ]
    await _seed_history_jobs(clean_pg_conn, schema, plan)
    expected = sorted({*archive_classes, *live_classes})[:_ERROR_CLASS_FACET_LIMIT]

    page = _read_history_page(await _get_history(admin_app(module_pg_pool, schema), "/history"))

    assert page.facet_options == expected
    assert page.facet_options == sorted(page.facet_options)
    assert len(page.facet_options) == _ERROR_CLASS_FACET_LIMIT
    assert page.filter_lists["error_class"] == "history-error-class-options"
    assert page.filter_maxlengths["error_class"] == "128"


async def test_history_error_class_filter_input_is_labelled(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The visible label targets the input's id: the placeholder is an
    example, not the control's accessible name."""
    page = _read_history_page(
        await _get_history(admin_app(module_pg_pool, module_pg_schema.schema_name), "/history")
    )
    assert page.filter_input_ids["error_class"] in page.label_targets


async def test_history_error_class_renders_escaped_and_survives_the_form(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A markup-bearing class renders as text in the cell and the input, and
    travels URL-encoded in the page-turn links: no filter value may become
    executable markup or break a generated URL."""
    schema = module_pg_schema.schema_name
    payload = '<script>alert("xss")</script>'
    plan = [
        _SeededJob(
            new_uuid(), "failed", payload, _ERROR_CLASS_BASE + timedelta(minutes=index), False
        )
        for index in range(_PAGE_SIZE + 1)
    ]
    await _seed_history_jobs(clean_pg_conn, schema, plan)
    app = admin_app(module_pg_pool, schema)

    html = await _get_history(app, f"/history?{urlencode({'error_class': payload})}")
    page = _read_history_page(html)

    assert payload not in html, "the cell, the title or an href emitted executable markup"
    assert "&lt;script&gt;" in html
    assert page.filter_values["error_class"] == payload
    assert {page.cell(job_id, "Error") for job_id in page.row_ids} == {payload}
    for href in (href for href in page.hrefs if "error_class=" in href):
        assert quote(payload, safe="/") in href, href
        assert "<script>" not in href


async def test_history_refuses_an_undeclared_query_parameter(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A mistyped filter is refused, not silently dropped: FastAPI ignores
    undeclared keys, and the unfiltered render would read as the answer to the
    operator's ask."""
    app = admin_app(module_pg_pool, module_pg_schema.schema_name)
    async with admin_client(app) as client:
        misspelt = await client.get("/history", params={"error_clas": _FILTERED_CLASS})
        valid = await client.get("/history", params={"error_class": _FILTERED_CLASS})
    assert misspelt.status_code == 400
    assert "error_clas" in misspelt.text
    assert valid.status_code == 200


async def test_history_error_class_filter_fails_closed_at_the_boundary(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A NUL is a clean 400 (not the driver's opaque 22021 500) and a value
    over the declared 128-character bound is a 422 before any bind."""
    app = admin_app(module_pg_pool, module_pg_schema.schema_name)
    async with admin_client(app) as client:
        nul = await client.get("/history", params={"error_class": "bad\x00name"})
        longest = await client.get("/history", params={"error_class": "x" * 128})
        too_long = await client.get("/history", params={"error_class": "x" * 129})
    assert nul.status_code == 400
    assert longest.status_code == 200
    assert too_long.status_code == 422


async def test_history_blank_error_class_means_no_filter(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A submitted-but-empty field is the operator clearing the filter, not an
    equality against the empty string (which would match nothing)."""
    schema = module_pg_schema.schema_name
    plan = _history_seed_plan()
    await _seed_history_jobs(clean_pg_conn, schema, plan)

    page = _read_history_page(
        await _get_history(admin_app(module_pg_pool, schema), "/history?error_class=")
    )

    assert page.metrics["Total"] == str(len(plan))


async def test_admin_performance_measurement_tracks_the_history_filter_binds(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The repository's real-PG measurement caller supplies the same actor,
    queue and error-class binds as the route instead of failing on $4."""
    from benchmarks.perf_hunt_pg import measure_admin

    times = await measure_admin(module_pg_pool, module_pg_schema.schema_name, runs=1)

    assert {
        "admin.history page[50, union]",
        "admin.history_summary",
    } <= times.samples.keys()


@pytest.mark.parametrize(
    ("with_recorded_classes", "expected_classes"),
    [
        (False, []),
        (True, ["DatabaseError", "TimeoutError", "ValueError", "ValueErrorInHandler"]),
    ],
    ids=["empty-schema", "recorded-classes"],
)
async def test_history_facet_is_read_once_per_cache_window(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    with_recorded_classes: bool,
    expected_classes: list[str],
) -> None:
    """Two renders inside the 30-second window share one facet read while each
    still queries its own rows. A successful empty answer is cached too: an
    empty history schema must not pay for the DISTINCT on every render."""
    schema = module_pg_schema.schema_name
    if with_recorded_classes:
        await _seed_history_jobs(clean_pg_conn, schema, _history_seed_plan())
    recording = _StatementLoggingPool(module_pg_pool)
    app = admin_app(recording, schema)  # pyright: ignore[reportArgumentType]  # Why: the logging proxy satisfies the pool surface the router uses.

    first = _read_history_page(await _get_history(app, "/history"))
    second = _read_history_page(await _get_history(app, "/history"))

    facet_reads = [sql for sql in recording.statements if "SELECT DISTINCT error_class" in sql]
    list_reads = [sql for sql in recording.statements if "SELECT id, actor, queue, status" in sql]
    assert len(facet_reads) == 1, f"the facet was re-read inside its window: {facet_reads}"
    assert len(list_reads) == 2, f"the page stopped reading its rows: {list_reads}"
    assert first.facet_options == second.facet_options == expected_classes


async def test_history_facet_cache_is_isolated_between_router_instances(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Two apps over the same pool and schema own separate cache windows.

    The second app must read the classes currently in its database rather than
    inheriting the first app's answer merely because both cache keys match.
    """
    schema = module_pg_schema.schema_name
    first_job = _SeededJob(new_uuid(), "failed", "FirstAppError", _ERROR_CLASS_BASE, False)
    await _seed_history_jobs(clean_pg_conn, schema, [first_job])
    first = _read_history_page(await _get_history(admin_app(module_pg_pool, schema), "/history"))
    assert first.facet_options == ["FirstAppError"]

    await clean_pg_conn.execute(f'TRUNCATE "{schema}".jobs, "{schema}".jobs_archive CASCADE')
    second_job = _SeededJob(new_uuid(), "failed", "SecondAppError", _ERROR_CLASS_BASE, False)
    await _seed_history_jobs(clean_pg_conn, schema, [second_job])
    second = _read_history_page(await _get_history(admin_app(module_pg_pool, schema), "/history"))

    assert second.facet_options == ["SecondAppError"]


@pytest.mark.parametrize(
    "facet_failure",
    [
        pytest.param(asyncpg.PostgresError("facet read failed"), id="sql-error"),
        pytest.param(asyncpg.InterfaceError("connection is closed"), id="connection-loss"),
        pytest.param(
            asyncpg.QueryCanceledError("canceling statement due to statement timeout"),
            id="statement-timeout",
        ),
    ],
)
async def test_history_facet_failure_degrades_without_poisoning_the_cache(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    structlog_capture: list[Any],
    facet_failure: Exception,
) -> None:
    """A failed facet read leaves the operator a working page (the exact-class
    filter still filters) and is logged; a failure is never cached as an empty
    answer, so the next render retries instead of serving no suggestions for
    the window. Connection loss and a statement-level timeout on this optional
    third read must degrade the same way as a SQL error, not turn the
    otherwise-readable page into a 503."""
    schema = module_pg_schema.schema_name
    await _seed_history_jobs(clean_pg_conn, schema, _history_seed_plan())
    failing = _FacetFailingPool(module_pg_pool, facet_failure)
    app = admin_app(failing, schema)  # pyright: ignore[reportArgumentType]  # Why: the proxy satisfies the pool surface the router uses.

    degraded = _read_history_page(
        await _get_history(app, f"/history?error_class={_FILTERED_CLASS}")
    )
    assert degraded.filter_values["error_class"] == _FILTERED_CLASS
    assert degraded.metrics["Total"] == str(_PAGE_SIZE + 1)
    assert degraded.facet_options == []
    assert any(
        entry.get("event") == "admin-history-facet-degraded" for entry in structlog_capture
    ), structlog_capture

    recovered = _read_history_page(await _get_history(app, "/history"))
    assert recovered.facet_options, "the failed read must not be cached as an empty facet"
    assert failing.facet_reads == 2


async def test_an_outer_deadline_during_the_optional_facet_fails_the_page(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[Any],
) -> None:
    """The facet degrades on its own statement failure, not on the page deadline.

    The required rows and summary complete without suspension, so the zero
    aggregate deadline first gets to fire while the optional facet is blocked.
    That cancellation belongs to the whole page and must answer 503 rather than
    being mistaken for a facet-only timeout that renders without suggestions.
    """

    class _FacetBlockingConnection(_FetchConn):
        def __init__(self) -> None:
            super().__init__(fetch_results=[[], []])
            self.facet_started = False

        async def fetch(self, query: str, *args: object) -> list[StubRecord]:
            if "SELECT DISTINCT error_class" in query:
                self.facet_started = True
                await asyncio.get_running_loop().create_future()
            return await super().fetch(query, *args)

    connection = _FacetBlockingConnection()
    monkeypatch.setattr(history_module, "PAGE_READ_DEADLINE_S", 0.0)
    with _build_history_app(_FetchPool(connection), monkeypatch) as client:
        response = client.get("/history", headers={"accept": "text/html"})

    assert response.status_code == 503, response.text[:400]
    assert response.headers["retry-after"] == "5"
    assert "The database query timed out" in response.text
    assert connection.facet_started, (
        "the deadline must expire during the facet, not an earlier read"
    )
    assert not [
        entry for entry in structlog_capture if entry.get("event") == "admin-history-facet-degraded"
    ], "an aggregate cancellation is not a facet-only failure"
    timeout_logs = [
        entry for entry in structlog_capture if entry.get("event") == "admin-postgres-timeout"
    ]
    assert len(timeout_logs) == 1, structlog_capture
    assert timeout_logs[0]["path"] == "/history"
    assert timeout_logs[0]["operation"] == "history-page"
    assert timeout_logs[0]["timeout_kind"] == "deadline"


class _StatementLoggingPool:
    """Recording proxy over the real pool: logs each statement, answers none."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self.statements: list[str] = []

    @asynccontextmanager
    async def acquire(self, **kwargs: object) -> AsyncGenerator[Any]:
        async with self._pool.acquire(**kwargs) as conn:  # type: ignore[call-overload]  # Why: the real pool's acquire kwargs pass through untouched.
            recorded = self.statements

            class _Recorder:
                async def fetch(self, sql: str, *args: object) -> Any:
                    recorded.append(sql)
                    return await conn.fetch(sql, *args)

                def __getattr__(self, name: str) -> Any:
                    return getattr(conn, name)

            yield _Recorder()


class _FacetFailingPool:
    """Pool whose first error-class facet read fails; later reads delegate."""

    def __init__(self, pool: asyncpg.Pool, failure: Exception) -> None:
        self._pool = pool
        self._failure = failure
        self.facet_reads = 0

    @asynccontextmanager
    async def acquire(self, **kwargs: object) -> AsyncGenerator[Any]:
        async with self._pool.acquire(**kwargs) as conn:  # type: ignore[call-overload]  # Why: the real pool's acquire kwargs pass through untouched.
            owner = self

            class _Recorder:
                async def fetch(self, sql: str, *args: object) -> Any:
                    if "SELECT DISTINCT error_class" in sql:
                        owner.facet_reads += 1
                        if owner.facet_reads == 1:
                            raise owner._failure
                    return await conn.fetch(sql, *args)

                def __getattr__(self, name: str) -> Any:
                    return getattr(conn, name)

            yield _Recorder()


class TestErrorClassFacetMemo:
    """The facet memo's window, key and bound: the behaviours the page's
    freshness and cross-app isolation rest on, driven by an injected clock."""

    def test_reuses_the_answer_inside_the_window_and_expires_after_it(self) -> None:
        now = [1000.0]
        memo = _ErrorClassFacetMemo(ttl=30.0, clock=lambda: now[0])
        pool = bounded(object())

        assert memo.fresh(pool, "taskq") is None
        memo.store(pool, "taskq", ["ValueError", "TimeoutError"])

        now[0] += 29.9
        assert memo.fresh(pool, "taskq") == ("ValueError", "TimeoutError")
        now[0] += 0.1
        assert memo.fresh(pool, "taskq") is None

    def test_answers_belong_to_one_pool_and_one_schema(self) -> None:
        raw_pool = object()
        memo = _ErrorClassFacetMemo(ttl=30.0, clock=lambda: 0.0)
        memo.store(bounded(raw_pool), "taskq", ["ValueError"])

        assert memo.fresh(bounded(raw_pool), "taskq") == ("ValueError",)
        assert memo.fresh(bounded(raw_pool), "other_schema") is None
        assert memo.fresh(bounded(object()), "taskq") is None

    def test_entries_are_bounded_evicting_the_oldest(self) -> None:
        memo = _ErrorClassFacetMemo(ttl=30.0, clock=lambda: 0.0, max_entries=2)
        first, second, third = object(), object(), object()
        memo.store(bounded(first), "taskq", ["A"])
        memo.store(bounded(second), "taskq", ["B"])
        memo.store(bounded(third), "taskq", ["C"])

        assert memo.fresh(bounded(first), "taskq") is None
        assert memo.fresh(bounded(second), "taskq") == ("B",)
        assert memo.fresh(bounded(third), "taskq") == ("C",)


# ── The recent-window summary, on real PostgreSQL ───────────────────────
#
# The cards used to count a bare LIMIT 1001 over an unordered UNION ALL: past
# 1,000 archived rows the limit filled from arbitrary archive pages, so the
# newest live failures vanished from the cards and the success rate, and row
# 1,001 was counted as though it were inside the window. These regressions seed
# real rows and read the served page: the cards describe exactly the table's
# first 1,000 matching rows in the walk's own order, row 1,001 only says the
# window was cut, and both reads answer to the shared bounded-read contract.

_WINDOW_BASE = datetime(2026, 9, 21, 9, 0, tzinfo=UTC)

#: The per-statement bound the admin's bounded-read contract applies, so a
#: lock-cancelled read can be told apart from an outer-deadline overrun.
_STATEMENT_TIMEOUT_S = 2.0


def _status_cards(page: _HistoryPage) -> dict[str, int]:
    """The per-status cards the page rendered, as counts."""
    return {
        status: int(page.metrics[status])
        for status in sorted(_ALL_STATUSES)
        if status in page.metrics
    }


def _success_rate_label(*, capped: bool) -> str:
    """The success-rate card's heading inside and beside the window."""
    return "Success rate (latest 1,000)" if capped else "Success Rate"


def _window_plan(count: int, *, oldest_status: str = "succeeded") -> list[_SeededJob]:
    """*count* matching rows with distinct finish times, alternating tables.

    Finish times grow with the index, so index 0 is the oldest row and the last
    index the newest. Alternating the two tables leaves the outer merge, not
    either tier's own limit, deciding the served order, and gives the oldest
    row (the first to fall out of the window) an observable status of its own.
    """
    return [
        _SeededJob(
            new_uuid(),
            oldest_status if index == 0 else "succeeded",
            None,
            _WINDOW_BASE + timedelta(seconds=index),
            archived=index % 2 == 0,
        )
        for index in range(count)
    ]


async def _seed_unfinished_live_job(
    conn: asyncpg.Connection, schema: str, job_id: UUID, *, created_at: datetime
) -> None:
    """One live, not-yet-terminal row: it has no ``finished_at`` to sort on."""
    await conn.execute(
        f"""INSERT INTO "{schema}".jobs (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                attempt, metadata, created_at, scheduled_at)
            VALUES ($1, 'send_email', 'default', '{{}}'::jsonb, 3, 'transient',
                'running', 1, '{{}}'::jsonb, $2, $2)""",
        job_id,
        created_at,
    )


@pytest.mark.integration
@pytest.mark.parametrize("count", [999, 1_000, 1_001])
async def test_history_summary_counts_the_exact_recent_window(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    count: int,
) -> None:
    """999 and 1,000 render exact totals; 1,001 caps the window and drops row
    1,001 from every number the cards show.

    The oldest row is the only failure, so a summary that counted row 1,001 (or
    a different 1,000 than the table serves first) would show a failure card and
    a success rate below 100% at the boundary.
    """
    schema = module_pg_schema.schema_name
    await _seed_history_jobs(clean_pg_conn, schema, _window_plan(count, oldest_status="failed"))

    html = await _get_history(admin_app(module_pg_pool, schema), "/history")
    page = _read_history_page(html)

    capped = count > _SUMMARY_WINDOW
    window_size = min(count, _SUMMARY_WINDOW)
    failed_in_window = 1 if count <= _SUMMARY_WINDOW else 0
    succeeded_in_window = window_size - failed_in_window
    expected_cards = {"succeeded": succeeded_in_window}
    if failed_in_window:
        expected_cards["failed"] = failed_in_window

    assert page.metrics["Total"] == (f"{window_size:,}+" if capped else f"{window_size:,}")
    assert _status_cards(page) == expected_cards, (
        "the cards must count exactly the first 1,000 rows in history order"
    )
    assert page.metrics[_success_rate_label(capped=capped)] == (
        f"{round(succeeded_in_window / window_size * 100, 1)}%"
    )
    if capped:
        assert "Latest 1,000 matching jobs (history order)" in html
    else:
        assert "Latest 1,000 matching jobs" not in html, "an exact answer must not cry wolf"
    assert "finished jobs" not in html


@pytest.mark.integration
async def test_history_summary_counts_newer_live_failures_over_a_large_archive(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Live failures newer than a >1,000-row archive lead the cards and the
    success rate, exactly as they lead the table.

    An unordered LIMIT over the union filled itself from the archive pages and
    dropped these rows entirely: the page showed a 100% success rate while the
    newest two jobs had failed. A status-filtered render over the same corpus
    also proves the selective predicate runs before either tier's limit.
    """
    schema = module_pg_schema.schema_name
    archive = [
        _SeededJob(new_uuid(), "succeeded", None, _WINDOW_BASE + timedelta(seconds=index), True)
        for index in range(1_050)
    ]
    live = [
        _SeededJob(
            new_uuid(), "failed", None, _WINDOW_BASE + timedelta(days=1, seconds=index), False
        )
        for index in range(2)
    ]
    await _seed_history_jobs(clean_pg_conn, schema, [*archive, *live])
    app = admin_app(module_pg_pool, schema)

    html = await _get_history(app, "/history")
    page = _read_history_page(html)

    assert page.row_ids[:2] == [str(job.job_id) for job in reversed(live)], (
        "the two live failures are the newest rows, so the table serves them first"
    )
    assert page.metrics["Total"] == "1,000+"
    assert _status_cards(page) == {"succeeded": 998, "failed": 2}
    assert page.metrics["Success rate (latest 1,000)"] == "99.8%"
    assert "Latest 1,000 matching jobs (history order)" in html

    filtered = _read_history_page(await _get_history(app, "/history?status=failed"))
    assert filtered.metrics["Total"] == "2"
    assert _status_cards(filtered) == {"failed": 2}
    assert filtered.metrics["Success Rate"] == "0.0%"


@pytest.mark.integration
async def test_history_summary_and_list_agree_on_ties_and_unfinished_rows(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Rows tied on ``finished_at``/``created_at`` are ordered (and counted) by
    ``id DESC``, and a non-terminal row with no ``finished_at`` sorts to the top
    of the walk's COALESCE ceiling, where the cards count it too."""
    schema = module_pg_schema.schema_name
    tied_time = _WINDOW_BASE
    tied = [
        _SeededJob(UUID(f"00000000-0000-0000-0000-{index:012d}"), "failed", None, tied_time, False)
        for index in (1, 2, 3)
    ]
    running_id = UUID("00000000-0000-0000-0000-0000000000ff")
    await _seed_history_jobs(clean_pg_conn, schema, tied)
    await _seed_unfinished_live_job(clean_pg_conn, schema, running_id, created_at=tied_time)

    html = await _get_history(
        admin_app(module_pg_pool, schema), "/history?status=failed&status=running"
    )
    page = _read_history_page(html)

    assert page.row_ids == [
        str(running_id),
        *(str(job.job_id) for job in reversed(tied)),
    ], "a null finished_at leads the COALESCE order, and equal tuples fall back to id DESC"
    assert page.metrics["Total"] == "4"
    assert _status_cards(page) == {"failed": 3, "running": 1}


def _filter_matrix_plan() -> list[_SeededJob]:
    """A corpus where every filter cuts a different, overlapping population.

    Classes, queues and actors overlap on purpose (``digest`` is a substring of
    two actor names, one class spans both tables, one status spans both), so a
    predicate that leaked between the summary and the list, or between the two
    union branches, changes a count.
    """
    plan: list[_SeededJob] = []

    def add(
        count: int,
        *,
        status: str,
        actor: str,
        queue: str,
        error_class: str | None,
        archived: bool,
    ) -> None:
        for _ in range(count):
            plan.append(
                _SeededJob(
                    new_uuid(),
                    status,
                    error_class,
                    _WINDOW_BASE + timedelta(minutes=len(plan)),
                    archived,
                    actor=actor,
                    queue=queue,
                )
            )

    add(
        4,
        status="succeeded",
        actor="send_email_digest",
        queue="default",
        error_class=None,
        archived=True,
    )
    add(
        3,
        status="failed",
        actor="send_alerts",
        queue="digest",
        error_class="ValueError",
        archived=True,
    )
    add(
        2,
        status="failed",
        actor="send_email_digest",
        queue="default",
        error_class="TimeoutError",
        archived=False,
    )
    add(
        1,
        status="crashed",
        actor="send_digests",
        queue="digest",
        error_class="ValueError",
        archived=False,
    )
    add(
        1,
        status="cancelled",
        actor="cleanup",
        queue="default",
        error_class=None,
        archived=False,
    )
    return plan


_FILTER_MATRIX_CASES: dict[str, tuple[str, Callable[[_SeededJob], bool]]] = {
    "unfiltered": ("", lambda job: True),
    "status": ("status=failed", lambda job: job.status == "failed"),
    "queue": ("queue=digest", lambda job: job.queue == "digest"),
    "error-class": ("error_class=ValueError", lambda job: job.error_class == "ValueError"),
    "actor-substring": ("actor=digest", lambda job: "digest" in job.actor),
}


@pytest.mark.integration
@pytest.mark.parametrize(
    ("query", "matches"),
    list(_FILTER_MATRIX_CASES.values()),
    ids=list(_FILTER_MATRIX_CASES),
)
async def test_history_summary_agrees_with_the_rows_every_filter_serves(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    query: str,
    matches: Callable[[_SeededJob], bool],
) -> None:
    """For each filter the cards count exactly the rows the table lists: the
    same predicates, on both union branches, for the rows and the metrics."""
    schema = module_pg_schema.schema_name
    plan = _filter_matrix_plan()
    await _seed_history_jobs(clean_pg_conn, schema, plan)
    matching = [job for job in plan if matches(job)]
    expected = Counter(job.status for job in matching)

    page = _read_history_page(
        await _get_history(admin_app(module_pg_pool, schema), f"/history?{query}")
    )

    assert set(page.row_ids) == {str(job.job_id) for job in matching}
    assert _status_cards(page) == dict(expected)
    assert page.metrics["Total"] == f"{len(matching):,}"


@pytest.mark.integration
async def test_history_summary_of_a_no_match_filter_counts_nothing(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A filter that matches no row renders a zero total and the empty state,
    never an unqualified count left over from the unfiltered page."""
    html = await _get_history(
        admin_app(module_pg_pool, module_pg_schema.schema_name), "/history?queue=absent"
    )
    page = _read_history_page(html)

    assert page.metrics["Total"] == "0"
    assert _status_cards(page) == {}
    assert "No jobs found matching the current filters." in html


# ── Bounded reads on /history and /api/history/stats ────────────────────


@pytest.mark.integration
async def test_a_lock_canceled_history_read_answers_the_timeout_surface(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    structlog_capture: list[Any],
) -> None:
    """A read blocked past its transaction-local 2 s bound answers the timeout
    surface on both routes, and the pooled connection keeps no session bound.

    A second session holds ``jobs`` under an ACCESS EXCLUSIVE lock, so only the
    per-statement ``statement_timeout`` can end either read. A leaked bound (a
    session-wide ``SET`` instead of the transaction-local one) would then break
    every later request on that connection.
    """
    schema = module_pg_schema.schema_name
    await _seed_history_jobs(
        clean_pg_conn, schema, [_SeededJob(new_uuid(), "failed", None, _WINDOW_BASE, False)]
    )
    # One physical session makes the post-timeout GUC check exact: a larger pool
    # could answer it through a connection the request never used.
    pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, max_size=1)
    try:
        async with pool.acquire() as conn:
            session_bound = await conn.fetchval("SHOW statement_timeout")

        locker = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            await locker.execute("BEGIN")
            await locker.execute(f'LOCK TABLE "{schema}".jobs IN ACCESS EXCLUSIVE MODE')

            started = time.monotonic()
            async with admin_client(admin_app(pool, schema)) as client:
                page = await client.get(
                    "/history", headers={"accept": "text/html,application/xhtml+xml"}
                )
                stats = await client.get("/api/history/stats")
            elapsed = time.monotonic() - started

            assert page.status_code == 503, (
                f"a stalled read must answer the timeout 503, not render: {page.status_code}"
            )
            assert page.headers["retry-after"] == "5"
            assert "The database query timed out" in page.text
            assert stats.status_code == 503
            assert stats.headers["retry-after"] == "5"
            assert stats.json() == {"detail": "postgres_timeout"}
            assert elapsed >= 2 * _STATEMENT_TIMEOUT_S, (
                "each route must have been ended by its own statement bound "
                f"(elapsed {elapsed:.1f}s)"
            )
            timeout_logs = [
                e for e in structlog_capture if e.get("event") == "admin-postgres-timeout"
            ]
            assert len(timeout_logs) == 2, structlog_capture
            assert [e["path"] for e in timeout_logs] == ["/history", "/api/history/stats"]
            assert [e["operation"] for e in timeout_logs] == ["history-page", "history-stats"]
            assert [e["timeout_kind"] for e in timeout_logs] == ["statement", "statement"]
            assert [e["error_type"] for e in timeout_logs] == [
                "QueryCanceledError",
                "QueryCanceledError",
            ]
            assert [e["schema"] for e in timeout_logs] == [schema, schema]
        finally:
            await locker.execute("ROLLBACK")
            await locker.close()

        async with pool.acquire() as conn:
            assert await conn.fetchval("SHOW statement_timeout") == session_bound, (
                "SET LOCAL must end with its transaction, never become the session's bound"
            )

        async with admin_client(admin_app(pool, schema)) as client:
            recovered = await client.get("/history")
            recovered_stats = await client.get("/api/history/stats")
        assert recovered.status_code == 200
        assert recovered_stats.status_code == 200
        assert recovered_stats.json()["actors"], "the next request must read the seeded job"
    finally:
        await pool.close()


@pytest.mark.integration
@pytest.mark.parametrize("path", ["/history", "/api/history/stats"])
async def test_an_outer_deadline_overrun_answers_503_and_the_next_request_recovers(
    monkeypatch: pytest.MonkeyPatch,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    structlog_capture: list[Any],
    path: str,
) -> None:
    """A zero aggregate deadline answers the timeout envelope on the page and
    the machine route, and the next request (deadline restored) reads normally.

    A deadline nothing can meet is cancelled at the first suspension point, so
    the route must fail as a timeout rather than as a half-read document.
    """
    schema = module_pg_schema.schema_name
    original_page_deadline = history_module.PAGE_READ_DEADLINE_S
    original_single_deadline = history_module.SINGLE_READ_DEADLINE_S
    monkeypatch.setattr(history_module, "PAGE_READ_DEADLINE_S", 0.0)
    monkeypatch.setattr(history_module, "SINGLE_READ_DEADLINE_S", 0.0)

    async with admin_client(admin_app(module_pg_pool, schema)) as client:
        overrun = await client.get(path, headers={"accept": "text/html,application/xhtml+xml"})
    assert overrun.status_code == 503, overrun.text[:400]
    assert overrun.headers["retry-after"] == "5"
    if path.startswith("/api/"):
        assert overrun.json() == {"detail": "postgres_timeout"}
    else:
        assert "The database query timed out" in overrun.text

    timeout_logs = [e for e in structlog_capture if e.get("event") == "admin-postgres-timeout"]
    assert len(timeout_logs) == 1, structlog_capture
    assert timeout_logs[0]["error_type"] == "TimeoutError"
    assert timeout_logs[0]["path"] == path
    assert timeout_logs[0]["operation"] == (
        "history-stats" if path.startswith("/api/") else "history-page"
    )
    assert timeout_logs[0]["timeout_kind"] == "deadline"
    assert timeout_logs[0]["deadline_s"] == 0.0
    assert timeout_logs[0]["schema"] == schema

    monkeypatch.setattr(history_module, "PAGE_READ_DEADLINE_S", original_page_deadline)
    monkeypatch.setattr(history_module, "SINGLE_READ_DEADLINE_S", original_single_deadline)
    async with admin_client(admin_app(module_pg_pool, schema)) as client:
        recovered = await client.get(path)
    assert recovered.status_code == 200, recovered.text[:400]


def test_history_header_subtitle_matches_applied_status_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The /history subtitle states the actual status scope of the query:
    terminal-only by default, all statuses when all eight are selected, and
    filtered otherwise."""
    from taskq.web.admin._constants import _ALL_STATUSES

    with _build_history_app(_FetchPool(_FetchConn([])), monkeypatch) as client:
        default_html = client.get("/history").text
        assert (
            "Terminal live and archived jobs by default "
            "(filter status for active jobs), newest first"
        ) in default_html
        assert "in every status" not in default_html

        all_params = [("status", s) for s in sorted(_ALL_STATUSES)]
        all_html = client.get("/history", params=all_params).text
        assert "Live and archived jobs in all statuses, newest first" in all_html

        filtered_html = client.get("/history", params={"status": "running"}).text
        assert "Filtered live and archived jobs, newest first" in filtered_html
