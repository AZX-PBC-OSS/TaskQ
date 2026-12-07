"""Tests for queue routes and templates in taskq.web.admin."""

# ruff: noqa: S608  # Why: every schema interpolation is a fixture-derived test
# identifier, and every value is $-bound (the tests/web_admin/test_batch_detail_pg.py
# header's own rule for the real-PG seeding this file carries).

import json
import re
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any, Self

import asyncpg
import httpx
import pytest
import structlog

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from fastapi import FastAPI  # Why: importorskip guard must precede.

from taskq._ids import new_uuid
from taskq.audit import ACTION_QUEUE_SET_MAX_CONCURRENT
from taskq.backend._dispatch import set_queue_max_concurrent
from taskq.constants import MAX_QUEUE_MAX_CONCURRENT
from taskq.ratelimit.registry import queue_concurrency_reservation_name
from taskq.testing.fixtures import ModulePgSchema
from taskq.web.admin import create_router

from . import StubConnection, StubRecord, _StubPool
from ._fixtures import (
    QUEUE_DRAINING_BADGE_RE,
    admin_app,
    queue_cap_cell_markup,
    render_queues_page,
)

# ── Queue routes: discovery and registration ───────────────────────────


pytestmark = [pytest.mark.fastapi]


async def _render_queues_page(pool: asyncpg.Pool, schema: str) -> str:
    return await render_queues_page(admin_app(pool, schema))


def test_queue_routes_registered_via_discovery(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """GET /queues and GET /queues/{queue} routes are present after create_router."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    route_paths = [getattr(r, "path", None) for r in bundle.router.routes]  # pyright: ignore[reportUnknownVariableType]  # Why: APIRouter.routes is not fully typed.
    assert "/queues" in route_paths
    assert any(p == "/queues/{queue:path}" for p in route_paths)  # pyright: ignore[reportUnknownVariableType]


def test_queue_overview_returns_html(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """GET /queues returns 200 with text/html content type."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/queues")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 200  # pyright: ignore[reportUnknownVariableType]
    ct = response.headers.get("content-type", "")  # pyright: ignore[reportUnknownVariableType]
    assert "text/html" in ct


def test_queue_detail_returns_html(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """GET /queues/{queue} returns 200 with text/html content type."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/queues/default")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 200  # pyright: ignore[reportUnknownVariableType]
    ct = response.headers.get("content-type", "")  # pyright: ignore[reportUnknownVariableType]
    assert "text/html" in ct


def test_queue_detail_nul_in_queue_name_returns_400(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """A %00 in the path's queue name is a clean 400, not an asyncpg 22021 500.

    The name is bound as a text parameter by every detail query - the same
    driver-level NUL class the list filters guard against.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/queues/bad%00name")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 400  # pyright: ignore[reportUnknownVariableType]
    assert "NUL" in response.text  # pyright: ignore[reportUnknownVariableType]


# ── Queue detail: invalid status filter ────────────────────────────────


def test_queue_detail_invalid_status_returns_400(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """Invalid ?status= value returns HTTP 400."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/queues/default?status=invalid")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 400  # pyright: ignore[reportUnknownVariableType]


# ── Queue detail: invalid cursor validation ────────────────────────────


def test_queue_detail_invalid_cursor_at_returns_400(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """DoD: Non-ISO8601 cursor_at returns HTTP 400."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get(  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
        "/queues/default?cursor_at=not-a-date&cursor_id=00000000-0000-0000-0000-000000000000"
    )
    assert response.status_code == 400  # pyright: ignore[reportUnknownVariableType]


def test_queue_detail_invalid_cursor_id_returns_400(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """DoD: Non-UUID cursor_id returns HTTP 400."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/queues/default?cursor_at=2025-01-01T00:00:00&cursor_id=not-a-uuid")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 400  # pyright: ignore[reportUnknownVariableType]


def test_queue_detail_partial_cursor_returns_400(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """DoD: Only one of cursor_at/cursor_id provided returns HTTP 400."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/queues/default?cursor_at=2025-01-01T00:00:00")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 400  # pyright: ignore[reportUnknownVariableType]


def test_queue_detail_cursor_id_only_returns_400(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """DoD: Only cursor_id provided (without cursor_at) returns HTTP 400."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/queues/default?cursor_id=00000000-0000-0000-0000-000000000000")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 400  # pyright: ignore[reportUnknownVariableType]


# ── Queue detail: cursor timestamp normalization ───────────────────────────


class _CursorRecordingConn(StubConnection):
    """Fail-closed connection double recording the cursor-page bind.

    The queue-detail cursor branch's contract lives at the driver boundary -
    the datetime handed to PostgreSQL for ``(scheduled_at, id) > ($3, $4)`` -
    so the tests below assert on exactly that bind, never on internals.
    """

    def __init__(self) -> None:
        super().__init__()
        self.fetch_queries: list[str] = []
        self.cursor_fetch_args: tuple[object, ...] | None = None

    async def fetch(self, query: str, *args: object) -> list[StubRecord]:
        self.fetch_queries.append(query)
        if "(scheduled_at, id) > " in query or "(scheduled_at, id) < " in query:
            self.cursor_fetch_args = args
        return await super().fetch(query, *args)


class _CursorRecordingPool:
    """Pool double yielding one recording connection per checkout."""

    def __init__(self, conn: _CursorRecordingConn) -> None:
        self._conn = conn

    def acquire(self, *, timeout: float | None = None) -> Self:
        return self

    async def __aenter__(self) -> _CursorRecordingConn:
        return self._conn

    async def __aexit__(self, *args: object) -> None:
        return None


def test_queue_detail_naive_cursor_at_binds_as_utc(
    make_app: Callable[..., Any],
) -> None:
    """A naive ISO cursor_at binds as a timezone-aware UTC datetime.

    asyncpg's timestamptz encoder reads a naive datetime in the serving
    process's local zone, so an unnormalized bind would shift the keyset
    seam by the host's own offset against the TIMESTAMPTZ column.
    """
    conn = _CursorRecordingConn()
    client = make_app(pool=_CursorRecordingPool(conn))
    response = client.get(  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
        "/queues/default?cursor_at=2025-06-01T12:00:00"
        "&cursor_id=00000000-0000-0000-0000-000000000001"
    )
    assert response.status_code == 200  # pyright: ignore[reportUnknownVariableType]
    assert conn.cursor_fetch_args is not None, "the cursor SQL path must run"
    queue, _status, bound_at, _cursor_id = conn.cursor_fetch_args
    assert queue == "default"
    assert bound_at == datetime(2025, 6, 1, 12, 0, tzinfo=UTC)
    assert getattr(bound_at, "tzinfo", None) == UTC, (
        "a naive cursor_at must bind timezone-aware UTC, not the local zone"
    )


def test_queue_detail_offset_bearing_cursor_at_binds_normalized_to_utc(
    make_app: Callable[..., Any],
) -> None:
    """An offset-bearing cursor_at binds at its instant, normalized to UTC.

    07:30+05:30 is 02:00Z - the same seam either way - but the bind must
    carry the UTC zone so the cursor's instant never depends on how the
    offset was spelled in the URL.
    """
    conn = _CursorRecordingConn()
    client = make_app(pool=_CursorRecordingPool(conn))
    response = client.get(  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
        "/queues/default?cursor_at=2025-06-01T07%3A30%3A00%2B05%3A30"
        "&cursor_id=00000000-0000-0000-0000-000000000001"
    )
    assert response.status_code == 200  # pyright: ignore[reportUnknownVariableType]
    assert conn.cursor_fetch_args is not None, "the cursor SQL path must run"
    _queue, _status, bound_at, _cursor_id = conn.cursor_fetch_args
    assert bound_at == datetime(2025, 6, 1, 2, 0, tzinfo=UTC)
    assert getattr(bound_at, "tzinfo", None) == UTC, (
        "an offset-bearing cursor_at must bind normalized to UTC"
    )


@pytest.mark.parametrize(
    "cursor_at",
    [
        "0001-01-01T00:00:00+05:30",
        "9999-12-31T23:59:59-05:30",
    ],
    ids=["utc-underflow", "utc-overflow"],
)
def test_queue_detail_cursor_at_outside_utc_datetime_range_returns_400(
    make_app: Callable[..., Any], cursor_at: str
) -> None:
    """An ISO timestamp whose UTC instant is unrepresentable is a clean 400."""
    conn = _CursorRecordingConn()
    client = make_app(pool=_CursorRecordingPool(conn))

    response = client.get(
        "/queues/default",
        params={
            "cursor_at": cursor_at,
            "cursor_id": "00000000-0000-0000-0000-000000000001",
        },
    )

    assert response.status_code == 400
    assert "cursor_at" in response.text
    assert conn.fetch_queries == [], "a refused cursor must not run a list query"


def test_queue_detail_whitespace_cursor_at_returns_400_not_page_one(
    make_app: Callable[..., Any],
) -> None:
    """A whitespace-only cursor_at (with a valid cursor_id) is a clean 400.

    parse_time_filter reads blank/whitespace as "absent"; a cursor is never
    absent here, so the request must fail closed before any read rather
    than silently reset pagination to page 1.
    """
    conn = _CursorRecordingConn()
    client = make_app(pool=_CursorRecordingPool(conn))
    response = client.get(  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
        "/queues/default?cursor_at=%20%20%20&cursor_id=00000000-0000-0000-0000-000000000001"
    )
    assert response.status_code == 400  # pyright: ignore[reportUnknownVariableType]
    assert "cursor_at" in response.text  # pyright: ignore[reportUnknownVariableType]
    assert conn.fetch_queries == [], "a refused cursor must not run a list query"


def test_queue_detail_empty_cursor_at_still_clears_to_first_page(
    make_app: Callable[..., Any],
) -> None:
    """An empty cursor_at stays "absent" - the first page, not a 400.

    The whitespace rejection above is deliberately narrower than the
    blank-normalization contract: an EMPTY cursor_at (a cleared or never-
    set form field) normalizes to None and serves page 1 as before. Only
    present-but-whitespace text is refused.
    """
    conn = _CursorRecordingConn()
    client = make_app(pool=_CursorRecordingPool(conn))
    response = client.get("/queues/default?cursor_at=")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 200  # pyright: ignore[reportUnknownVariableType]
    assert conn.cursor_fetch_args is None, "no cursor params must take the first-page SQL path"


# ── Queue detail: no cursor on first page ──────────────────────────────


def test_queue_detail_first_page_no_cursor_params(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """First page loads without cursor params and returns 200."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/queues/default")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 200  # pyright: ignore[reportUnknownVariableType]


# ── Queue detail: status tab defaults to pending ───────────────────────


def test_queue_detail_default_status_is_pending(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """Default status filter is 'pending' - the pending tab carries the active class."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/queues/default")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 200  # pyright: ignore[reportUnknownVariableType]
    html = response.text  # pyright: ignore[reportUnknownVariableType]
    assert "border-blue-500" in html and "pending" in html


# ── Templates extend _base.html ────────────────────────────────────────


def test_queues_template_extends_base(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """DoD: queues.html extends _base.html."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    source = env.loader.get_source(env, "queues.html")[0]  # pyright: ignore[reportOptionalMemberAccess, reportUnknownMemberType]  # Why: loader is set by create_router.
    assert 'extends "_base.html"' in source


def test_queue_detail_template_extends_base(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """DoD: queue_detail.html extends _base.html."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    source = env.loader.get_source(env, "queue_detail.html")[0]  # pyright: ignore[reportOptionalMemberAccess, reportUnknownMemberType]  # Why: loader is set by create_router.
    assert 'extends "_base.html"' in source


# ── Template rendering with data ────────────────────────────────────────


def test_queues_template_renders_queue_data(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """queues.html renders queue names and counts from template data."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("queues.html")
    html = template.render(
        queues=[
            {"queue": "default", "pending_count": 5, "scheduled_count": 2, "running_count": 1},
            {"queue": "emails", "pending_count": 0, "scheduled_count": 0, "running_count": 3},
        ]
    )
    assert "default" in html
    assert "emails" in html
    assert "/queues/default" in html
    assert "/queues/emails" in html


def test_queue_detail_template_renders_pagination_link(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """queue_detail.html renders next-page link when has_next is True."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("queue_detail.html")
    html = template.render(
        queue_name="default",
        status="pending",
        jobs=[
            {
                "id": "abc-123",
                "actor": "send_email",
                "status": "pending",
                "scheduled_at": "2025-01-01T00:00:00",
                "attempt": 1,
                "max_attempts": 3,
            }
        ],
        has_next=True,
        next_cursor_at="2025-01-01T00:01:00",
        next_cursor_id="def-456",
        allowed_statuses=["pending", "running", "scheduled"],
    )
    assert "Next page" in html
    assert "cursor_at=2025-01-01T00%3A01%3A00" in html
    assert "cursor_id=def-456" in html


def test_queue_detail_template_urlencodes_timezone_cursor(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """Timezone-aware cursor_at with + is URL-encoded so + is not parsed as a space."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("queue_detail.html")
    html = template.render(
        queue_name="default",
        status="pending",
        jobs=[
            {
                "id": "abc-123",
                "actor": "send_email",
                "status": "pending",
                "scheduled_at": "2025-01-01T00:00:00",
                "attempt": 1,
                "max_attempts": 3,
            }
        ],
        has_next=True,
        next_cursor_at="2025-01-01T00:00:00+00:00",
        next_cursor_id="00000000-0000-0000-0000-000000000000",
        allowed_statuses=["pending", "running", "scheduled"],
    )
    assert "Next page" in html
    assert "cursor_at=2025-01-01T00%3A00%3A00%2B00%3A00" in html
    assert "cursor_id=00000000-0000-0000-0000-000000000000" in html


def test_queue_detail_template_no_pagination_link_when_last_page(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
) -> None:
    """queue_detail.html does not render next-page link when has_next is False."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("queue_detail.html")
    html = template.render(
        queue_name="default",
        status="pending",
        jobs=[],
        has_next=False,
        next_cursor_at=None,
        next_cursor_id=None,
        allowed_statuses=["pending", "running", "scheduled"],
    )
    assert "Next page" not in html


def _queue_detail_job_row(**overrides: Any) -> dict[str, Any]:
    """One queue-detail row as the route hands it to the template."""
    row: dict[str, Any] = {
        "id": "abc-123",
        "actor": "send_email",
        "status": "pending",
        "scheduled_at": "2025-01-01T00:00:00",
        "attempt": 1,
        "max_attempts": 3,
        "retry_kind": "transient",
    }
    row.update(overrides)
    return row


def _render_queue_detail(stub_pool: _StubPool, jobs: list[dict[str, Any]]) -> str:
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    template = bundle.templates.get_template("queue_detail.html")
    return template.render(
        queue_name="default",
        status="pending",
        jobs=jobs,
        has_next=False,
        next_cursor_at=None,
        next_cursor_id=None,
        allowed_statuses=["pending", "running", "scheduled"],
    )


def test_queue_detail_marks_max_attempts_inert_for_indefinite_retry(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """An indefinite-kind row ignores max_attempts entirely (retries.md §2):
    the stored ceiling is inert, so the queue-detail Attempt cell renders
    the shared ``attempt_budget`` marker - a live row can sit at attempt
    168 over a stored 3, and "168/3" reads as a lie about what is enforced."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    html = _render_queue_detail(
        stub_pool,
        [_queue_detail_job_row(attempt=168, retry_kind="indefinite")],
    )
    assert "168 / — (indefinite)" in html, (
        "the inert ceiling must render as — (indefinite), keeping the real attempt count visible"
    )
    assert "168/3" not in html, (
        "rendering the stored max_attempts as-is advertises a budget the job is not enforcing"
    )

    html = _render_queue_detail(
        stub_pool,
        [_queue_detail_job_row(attempt=2, retry_kind="transient")],
    )
    assert "2 / 3" in html
    assert "— (indefinite)" not in html


def test_queue_detail_queries_select_retry_kind() -> None:
    """The marker needs retry_kind selected: a column the query never
    fetches can never be rendered (the jobs-list pin's shape)."""
    from taskq.web.admin.queues import _QUEUE_DETAIL_SQL_CURSOR, _QUEUE_DETAIL_SQL_FIRST

    for name, sql in (
        ("_QUEUE_DETAIL_SQL_FIRST", _QUEUE_DETAIL_SQL_FIRST),
        ("_QUEUE_DETAIL_SQL_CURSOR", _QUEUE_DETAIL_SQL_CURSOR),
    ):
        assert "retry_kind" in sql.lower(), (
            f"{name} must select retry_kind so the queue-detail Attempt cell "
            "can mark an indefinite row's ceiling inert"
        )


# ── Queue list: live workers and stranded roll-ups ────────────────────
#
# The list view carries the leader-sampled pressure signals per queue:
# live workers (the queue-depth sampler's read over workers_last_seen_idx)
# and stranded pending/scheduled rows (the stranded-jobs detector's TWO
# dispatch-invisible legs only — no actor_config row, an unserved routing
# queue — grouped by routing queue; the detector's run-scoped
# workflow_root_missing leg is NOT counted here). Both are parameterized
# reads over existing partial indexes with the batches page's 200-row
# cap.


async def _seed_pending_job(
    conn: asyncpg.Connection,
    schema: str,
    *,
    queue: str,
    actor: str = "test_actor",
) -> None:
    """One minimal pending job row (the batch-detail pack's insert shape)."""
    await conn.execute(
        f"""INSERT INTO "{schema}".jobs (
                id, actor, queue, payload, payload_schema_ver, max_attempts,
                retry_kind, status, priority, attempt, metadata,
                created_at, scheduled_at)
            VALUES ($1, $2, $3, '{{}}'::jsonb, 1, 3, 'transient', 'pending', 0, 0,
                '{{}}'::jsonb, now(), now())""",
        new_uuid(),
        actor,
        queue,
    )


async def test_queue_overview_merges_live_workers_and_stranded(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """GET /queues merges the live-worker and stranded reads into the per-queue
    rows, over real rows: three live workers heartbeating on 'default' make
    its Live Workers cell green with 3, and four pending rows whose actor has
    no actor_config row land on 'stuck' with the stranded badge carrying
    their count - the no-actor-config strand shape, computed by the page's
    own stranded SQL."""
    schema = module_pg_schema.schema_name
    for _ in range(3):
        await clean_pg_conn.execute(
            f'INSERT INTO "{schema}".workers (id, hostname, pid, queues) '
            "VALUES ($1, $2, 1234, $3::text[])",
            new_uuid(),
            "worker-live",
            ["default"],
        )
    for _ in range(5):
        await _seed_pending_job(clean_pg_conn, schema, queue="default")
    for _ in range(4):
        await _seed_pending_job(clean_pg_conn, schema, queue="stuck", actor="no_config_actor")

    html = await _render_queues_page(module_pg_pool, schema)
    assert "Live Workers" in html
    assert "Stranded" in html
    badge = re.search(
        r'title="Pending/scheduled jobs here can never dispatch[^"]*">(\d+)</span>', html
    )
    assert badge is not None and badge.group(1) == "4", (
        "the stranded badge must carry the real stranded count for the "
        f"no-config actor's queue, got: {badge and badge.group(1)!r}"
    )
    live = re.search(r"text-green-600[^>]*>(\d+)</span>", html)
    assert live is not None and live.group(1) == "3", (
        "the live-workers cell must carry the real live-worker count, got "
        f"{live and live.group(1)!r}"
    )
    # The stranded queue's own row rendered (its count rides the merge).
    assert "stuck" in html


def test_queue_list_renders_live_workers_and_stranded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The queues table renders the live-worker count and stranded flag per queue."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(_StubPool())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    template = bundle.templates.get_template("queues.html")
    html = template.render(
        queues=[
            {
                "queue": "default",
                "pending_count": 5,
                "scheduled_count": 2,
                "running_count": 1,
                "failed_count": 0,
                "live_workers": 3,
                "stranded_count": 0,
            },
            {
                "queue": "stuck",
                "pending_count": 7,
                "scheduled_count": 0,
                "running_count": 0,
                "failed_count": 0,
                "live_workers": 0,
                "stranded_count": 4,
            },
        ],
        orphan_queues=frozenset(),
    )
    assert "Live Workers" in html
    assert "Stranded" in html
    assert "3" in html


def test_queue_list_defaults_new_columns_when_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Queue rows without the new keys render 0, not an undefined error."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(_StubPool())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    template = bundle.templates.get_template("queues.html")
    html = template.render(
        queues=[
            {"queue": "default", "pending_count": 5, "scheduled_count": 2, "running_count": 1},
        ],
        orphan_queues=frozenset(),
    )
    assert "default" in html


def test_queue_pressure_reads_are_parameterized_and_bounded() -> None:
    """The live-worker and stranded reads take the liveness window as $1,
    bound the server clock with statement_timestamp(), and cap their rows."""
    from taskq.web.admin.queues import (
        _QUEUE_LIVE_WORKERS_SQL,
        _QUEUE_ROW_CAP,
        _QUEUE_STRANDED_SQL,
    )

    for name, sql in (
        ("_QUEUE_LIVE_WORKERS_SQL", _QUEUE_LIVE_WORKERS_SQL),
        ("_QUEUE_STRANDED_SQL", _QUEUE_STRANDED_SQL),
    ):
        assert "$1" in sql, f"{name} must bind the liveness window as a parameter"
        assert "statement_timestamp()" in sql, (
            f"{name} must use the STABLE server clock so the bound stays a "
            "btree index condition (the samplers' two-clock rule)"
        )
        assert f"LIMIT {_QUEUE_ROW_CAP}" in sql, f"{name} must cap its row count"

    stranded = _QUEUE_STRANDED_SQL.format(schema="taskq")
    live = _QUEUE_LIVE_WORKERS_SQL.format(schema="taskq")
    assert 'FROM "taskq".workers' in live
    # The stranded read covers only the live statuses: no terminal row
    # enters it, and nothing reads the archive here.
    assert "status IN ('pending', 'scheduled')" in stranded
    for terminal in ("succeeded", "failed", "crashed", "abandoned", "cancelled"):
        assert terminal not in stranded
        assert terminal not in live


def test_queue_live_workers_read_matches_the_leader_sampler_shape() -> None:
    """The page's live-worker read is the queue-depth sampler's SQL, capped."""
    from taskq.web.admin.queues import _QUEUE_LIVE_WORKERS_SQL
    from taskq.worker._leader_sweeps import _QUERY_QUEUE_LIVE_WORKERS_SQL_TEMPLATE

    sampler_core = (
        _QUERY_QUEUE_LIVE_WORKERS_SQL_TEMPLATE.format(schema="taskq").split("WHERE", 1)[1].strip()
    )
    assert sampler_core in _QUEUE_LIVE_WORKERS_SQL.format(schema="taskq"), (
        "the queues page must reuse the leader sampler's live-worker SQL "
        "shape, not a second definition of 'live'"
    )


# ── Issue #337: the overview's roll-up is bounded, and the page's poll ────
#
# The overview GROUP BY ran with no LIMIT (unbounded under high queue-label
# cardinality) while the page double-fetched: the full-page meta refresh
# and the htmx poll both fired, because only jobs set suppress_refresh.


def test_queue_overview_sql_caps_its_rows() -> None:
    """The overview GROUP BY carries the same 200-row cap the page's other
    reads already take — one row per queue label, never unbounded."""
    from taskq.web.admin.queues import _QUEUE_OVERVIEW_SQL, _QUEUE_ROW_CAP

    assert f"LIMIT {_QUEUE_ROW_CAP}" in _QUEUE_OVERVIEW_SQL, (
        "the overview roll-up must cap its row count like the live-worker "
        "and stranded reads on the same page"
    )


def test_queue_overview_page_uses_exactly_one_refresh_transport_per_mode(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """The queues page never runs both refresh transports at once (that
    double-fetch was #337's complaint), and polling mode keeps its no-JS
    liveness (test_web_admin_integration pins the meta refresh there):
    POLLING mode renders the meta refresh and no htmx poll; REALTIME mode
    renders the htmx poll and no meta refresh."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    polling = make_app()
    polling_html = polling.get("/queues").text  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType]
    assert 'http-equiv="refresh"' in polling_html, (
        "polling mode's no-JS liveness: the meta refresh is the transport"
    )
    assert "hx-get" not in polling_html, (
        "polling mode runs ONE transport: the htmx poll must be off"
    )

    async def _realtime_ctx(
        redis_client: object | None = None,
    ) -> tuple[
        str, str
    ]:  # Why: replaces the whole dependency, so these parameters are never resolved; the stub ignores the client - its verdict is deterministic.
        return ("realtime", "real-time mode")

    import taskq.web.admin.queues as queues_module

    monkeypatch.setattr(queues_module, "get_realtime_ctx", _realtime_ctx)
    realtime_html = make_app().get("/queues").text  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType]
    assert 'http-equiv="refresh"' not in realtime_html, (
        "realtime mode's htmx poll is the page's only refresh: a meta "
        "refresh alongside it is the double-fetch"
    )
    assert "hx-get" in realtime_html, "the htmx poll is realtime's transport"


def test_queue_overview_htmx_poll_returns_the_table_partial(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """An HX-Request poll of /queues returns the table partial alone —
    the jobs page's own partial-poll contract — not the whole document."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/queues", headers={"HX-Request": "true"})  # pyright: ignore[reportUnknownVariableType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownVariableType]
    html = response.text  # pyright: ignore[reportUnknownVariableType]
    assert "<html" not in html, "the poll must return the partial, not the full page"
    assert 'id="queue-table-wrap"' in html


def test_queue_overview_poll_fragment_carries_the_poll_attributes(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """The swapped-in fragment keeps the hx-get poll alive in REALTIME mode:
    the wrapper's poll attributes ride the partial, or the second tick
    never fires. Polling mode's fragment carries none - the meta refresh
    is that mode's only transport."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    async def _realtime_ctx(
        redis_client: object | None = None,
    ) -> tuple[
        str, str
    ]:  # Why: replaces the whole dependency, so these parameters are never resolved; the stub ignores the client - its verdict is deterministic.
        return ("realtime", "real-time mode")

    import taskq.web.admin.queues as queues_module

    monkeypatch.setattr(queues_module, "get_realtime_ctx", _realtime_ctx)
    client = make_app()
    response = client.get("/queues", headers={"HX-Request": "true"})  # pyright: ignore[reportUnknownVariableType]
    html = response.text  # pyright: ignore[reportUnknownVariableType]
    assert "hx-trigger" in html and "hx-select" in html and "hx-swap" in html


async def test_queue_overview_renders_truncation_notice_when_the_cap_bites(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """At the row cap the page says so, the batches page's own idiom:
    a capped read-only render must never read as the whole population.
    Seeded over real rows: one pending job on each of _QUEUE_ROW_CAP distinct
    queue labels makes the GROUP BY return exactly the cap."""
    from taskq.web.admin.queues import _QUEUE_ROW_CAP

    schema = module_pg_schema.schema_name
    await clean_pg_conn.executemany(
        f"""INSERT INTO "{schema}".jobs (
                id, actor, queue, payload, payload_schema_ver, max_attempts,
                retry_kind, status, priority, attempt, metadata,
                created_at, scheduled_at)
            VALUES ($1, 'test_actor', $2, '{{}}'::jsonb, 1, 3, 'transient',
                'pending', 0, 0, '{{}}'::jsonb, now(), now())""",
        [(new_uuid(), f"queue-{i:03d}") for i in range(_QUEUE_ROW_CAP)],
    )
    html = await _render_queues_page(module_pg_pool, schema)
    assert "Showing the" in html, "a capped overview must tell the operator the cap bit"


async def test_queue_overview_no_truncation_notice_under_the_cap(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Under the cap no notice renders: the page must not cry wolf."""
    schema = module_pg_schema.schema_name
    await _seed_pending_job(clean_pg_conn, schema, queue="default")
    html = await _render_queues_page(module_pg_pool, schema)
    assert "Showing the" not in html


# ── Issue #337: unknown filter params are refused, not silently dropped ──


def test_queue_overview_rejects_unknown_filter_params(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """The overview declares no filters, so any query param is undeclared:
    FastAPI would drop it and 200-unfiltered; the page 400s instead."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/queues?status=pending")
    assert response.status_code == 400
    assert "status" in response.text
    assert client.get("/queues").status_code == 200


def test_queue_detail_rejects_unknown_filter_params(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """The queue detail page 400s on a param it does not declare (its
    declared status/cursor params keep rendering)."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/queues/default?bogus=1")
    assert response.status_code == 400
    assert "bogus" in response.text
    ok = client.get("/queues/default?status=running")
    assert ok.status_code == 200


# ── pause / resume: the operator mutation surface ──────────────────────
#
# One transaction per mutation (the row change and its audit row commit
# together), require_actions_enabled BEFORE validate_csrf (a disabled
# deployment answers the configuration message, never a CSRF error that
# reads as a bug), and the pause state rendered with its age so a forgotten
# pause is visible.

_ACTIONS_DISABLED_DETAIL = (
    "Actions are disabled on this deployment (TASKQ_ADMIN_ACTIONS_ENABLED=false)"
)


def _mutable_admin_app(
    pool: asyncpg.Pool,
    schema: str,
    monkeypatch: pytest.MonkeyPatch,
    *,
    admin_actions_enabled: bool = True,
) -> FastAPI:
    """The shared admin app with the actions toggle set for this test.

    Only the toggle is set here: the suite's autouse ``_dev_env`` fixture
    already answers the dev environment and the Secure-cookie override httpx
    needs over http://test, and the shared builder owns the app wiring. The
    setenv must precede the build: ``create_router`` loads ``TaskQSettings``
    internally.
    """
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true" if admin_actions_enabled else "false")
    return admin_app(pool, schema)


async def _post_with_csrf(
    app: FastAPI, url: str, data: dict[str, str] | None = None
) -> httpx.Response:
    from tests.web_admin._fixtures import get_csrf_then_post

    return await get_csrf_then_post(app, "/queues", url, data)


async def _paused_at(conn: asyncpg.Connection, schema: str, queue: str) -> Any:
    return await conn.fetchval(
        f'SELECT paused_at FROM "{schema}".queues WHERE name = $1',  # Why: fixture-derived schema; name bound.
        queue,
    )


async def _audit_rows(conn: asyncpg.Connection, schema: str) -> list[dict[str, Any]]:
    records = await conn.fetch(
        f'SELECT action, target_type, target_id, detail FROM "{schema}".admin_audit '  # Why: fixture-derived schema.
        "ORDER BY id"
    )
    return [dict(r) for r in records]


@asynccontextmanager
async def _audit_table_unavailable(
    conn: asyncpg.Connection, schema: str
) -> AsyncGenerator[None, None]:
    """Make the next audit write fail at the real database boundary.

    Renamed, not dropped, and restored on the way out: this module shares one
    schema, so a dropped table would break every later test in it (the rename
    keeps the OID, so the pool's cached plans stay valid too). Failing the
    INSERT itself is what drives the route's transaction rollback, rather than
    replacing the collaborator that would have written it.
    """
    await conn.execute(f'ALTER TABLE "{schema}".admin_audit RENAME TO admin_audit_unavailable')
    try:
        yield
    finally:
        await conn.execute(f'ALTER TABLE "{schema}".admin_audit_unavailable RENAME TO admin_audit')


async def test_pause_post_pauses_the_queue_and_audits_it(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The button pauses the queue and records who did it, in one write."""
    schema = module_pg_schema.schema_name
    app = _mutable_admin_app(module_pg_pool, schema, monkeypatch)

    with structlog.testing.capture_logs() as captured:
        resp = await _post_with_csrf(app, "/queues/email/pause")

    assert resp.status_code == 303, resp.text
    assert [e["event"] for e in captured if e.get("kind") == "admin_queue_pause"] == [
        "admin-queue-paused"
    ]
    assert resp.headers["location"] == "/queues"
    assert await _paused_at(clean_pg_conn, schema, "email") is not None, (
        "the POST did not pause the queue; the audit row alone would then "
        "describe a mutation that never happened"
    )
    audit = await _audit_rows(clean_pg_conn, schema)
    assert [(r["action"], r["target_type"], r["target_id"]) for r in audit] == [
        ("queue.pause", "queue", "email")
    ]


async def test_pause_post_preserves_the_full_queue_name_in_its_audit_detail(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A maximum-length queue name must remain identifiable in its audit row.

    ``target_id`` is deliberately bounded, so the action detail carries the
    exact name as well; otherwise two valid names sharing the bounded prefix
    are indistinguishable in the trail.
    """
    schema = module_pg_schema.schema_name
    queue = "q" + "x" * 254  # 255 characters: the queue-name boundary, not an invalid input.
    app = _mutable_admin_app(module_pg_pool, schema, monkeypatch)

    resp = await _post_with_csrf(app, f"/queues/{queue}/pause")

    assert resp.status_code == 303, resp.text
    audit = await _audit_rows(clean_pg_conn, schema)
    assert len(audit) == 1
    detail = audit[0]["detail"]
    if isinstance(detail, str):
        detail = json.loads(detail)
    assert detail["queue"] == queue


async def test_pause_post_rolls_back_when_the_audit_write_fails(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An audit failure must not leave an unaudited pause committed."""
    schema = module_pg_schema.schema_name
    app = _mutable_admin_app(module_pg_pool, schema, monkeypatch)

    async with _audit_table_unavailable(clean_pg_conn, schema):
        with pytest.raises(asyncpg.UndefinedTableError):
            await _post_with_csrf(app, "/queues/email/pause")

        queue_rows = await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".queues WHERE name = $1',
            "email",
        )
        assert queue_rows == 0, "the queue mutation survived its failed audit transaction"


async def test_resume_post_clears_the_pause_and_audits_it(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = module_pg_schema.schema_name
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".queues (name, paused_at) '  # Why: fixture-derived schema.
        "VALUES ('email', clock_timestamp())",
    )
    app = _mutable_admin_app(module_pg_pool, schema, monkeypatch)

    with structlog.testing.capture_logs() as captured:
        resp = await _post_with_csrf(app, "/queues/email/resume")

    assert resp.status_code == 303, resp.text
    assert [e["event"] for e in captured if e.get("kind") == "admin_queue_resume"] == [
        "admin-queue-resumed"
    ]
    assert not any(e.get("kind") == "admin_queue_pause" for e in captured)
    assert await _paused_at(clean_pg_conn, schema, "email") is None
    audit = await _audit_rows(clean_pg_conn, schema)
    assert [(r["action"], r["target_type"], r["target_id"]) for r in audit] == [
        ("queue.resume", "queue", "email")
    ]


async def test_pause_post_on_a_disabled_deployment_names_the_config(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """require_actions_enabled precedes validate_csrf: a disabled deployment
    answers the actionable configuration message even for a POST with no
    CSRF token at all, instead of a CSRF error that reads as a bug."""
    schema = module_pg_schema.schema_name
    app = _mutable_admin_app(module_pg_pool, schema, monkeypatch, admin_actions_enabled=False)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as client:
        resp = await client.post("/queues/email/pause")

    assert resp.status_code == 403
    assert _ACTIONS_DISABLED_DETAIL in resp.text


async def test_pause_post_without_a_csrf_token_is_refused(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The synchronizer token still guards the route when actions are on."""
    schema = module_pg_schema.schema_name
    app = _mutable_admin_app(module_pg_pool, schema, monkeypatch)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as client:
        await client.get("/queues")
        resp = await client.post("/queues/email/pause")

    assert resp.status_code == 403
    assert "CSRF" in resp.text
    assert await _paused_at(clean_pg_conn, schema, "email") is None, (
        "a refused request must not have written the pause"
    )


async def test_queue_overview_renders_pause_state_age_and_control(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A paused queue with no active jobs still renders (its pause state is
    why the operator opened the page), showing the age and a Resume control;
    a running queue shows a Pause control."""
    schema = module_pg_schema.schema_name
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".queues (name, paused_at) '  # Why: fixture-derived schema.
        "VALUES ('paused-q', clock_timestamp() - interval '3 days'), "
        "('running-q', NULL)",
    )
    app = _mutable_admin_app(module_pg_pool, schema, monkeypatch)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        html = (await client.get("/queues")).text

    assert "paused-q" in html, "a configured queue with no active jobs must still render"
    assert "Paused" in html and "3 days" in html, (
        "the pause age is the whole point of storing the instant: a forgotten "
        "pause must be visible on the page"
    )
    assert 'action="/queues/paused-q/resume"' in html
    assert 'action="/queues/running-q/pause"' in html


async def test_queue_overview_omits_controls_when_actions_are_disabled(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A read-only deployment renders the state without a dead button: no
    pause control, no cap Edit link on the overview, and no cap form on the
    queue detail page - only the read-only capacity the state shows."""
    schema = module_pg_schema.schema_name
    await clean_pg_conn.execute(
        f"INSERT INTO \"{schema}\".queues (name) VALUES ('readonly-q')",  # Why: fixture-derived schema.
    )
    app = _mutable_admin_app(module_pg_pool, schema, monkeypatch, admin_actions_enabled=False)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        html = (await client.get("/queues")).text
        detail = (await client.get("/queues/readonly-q")).text

    assert "readonly-q" in html
    assert "/queues/readonly-q/pause" not in html
    assert "/queues/readonly-q/max-concurrent" not in html, (
        "the cap control is a mutation too: a read-only deployment renders the "
        "state without it, on the overview and the detail page alike"
    )
    assert "/queues/readonly-q#queue-capacity" not in html, (
        "the Edit link leads to a mutation surface: a read-only deployment must not offer it"
    )
    assert 'id="queue-capacity"' in detail, (
        "the detail page still shows the queue's capacity read-only"
    )
    assert "/queues/readonly-q/max-concurrent" not in detail, (
        "the detail page's capacity section must render no mutation form on a read-only deployment"
    )


async def test_queue_overview_prioritizes_active_and_paused_queues_over_idle_configured_overflow(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When idle unpaused configured queues fill the 200-row cap, active
    job-bearing queues and paused queues (with their Resume control) must
    still be surfaced ahead of idle unpaused configured rows."""
    schema = module_pg_schema.schema_name
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".queues (name) '  # Why: fixture-derived schema.
        "SELECT 'a-cfg-' || lpad(g::text, 3, '0') FROM generate_series(1, 200) AS g"
    )
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".queues (name, paused_at) '  # Why: fixture-derived schema.
        "VALUES ('z-paused', clock_timestamp() - interval '1 hour')"
    )
    await _seed_pending_job(clean_pg_conn, schema, queue="z-backlog")

    app = _mutable_admin_app(module_pg_pool, schema, monkeypatch)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        html = (await client.get("/queues")).text

    assert 'href="/queues/z-backlog"' in html, (
        "active job-bearing queue was hidden behind 200 idle configured rows"
    )
    assert 'href="/queues/z-paused"' in html, (
        "paused queue was hidden behind 200 idle configured rows"
    )
    assert 'action="/queues/z-paused/resume"' in html, (
        "paused queue Resume control was hidden behind 200 idle configured rows"
    )
    assert "taskq queues list" in html, (
        "truncation notice must direct operators to `taskq queues list` for omitted queues"
    )


async def test_queue_overview_pause_and_resume_buttons_carry_accessible_names(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repeated Pause/Resume buttons across rows must expose distinct
    accessible names naming both the action and the target queue."""
    schema = module_pg_schema.schema_name
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".queues (name, paused_at) '  # Why: fixture-derived schema.
        "VALUES ('paused-q', clock_timestamp()), ('running-q', NULL)"
    )
    app = _mutable_admin_app(module_pg_pool, schema, monkeypatch)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        html = (await client.get("/queues")).text

    assert 'aria-label="Resume queue paused-q"' in html
    assert 'aria-label="Pause queue running-q"' in html


# ── queue cap: the /queues capacity column ─────────────────────────────
#
# The cap is a leased-slot bucket in reservation_slots, so the page reads the
# stored cap from the queues row and the bucket's occupancy from one grouped
# read: capacity in use (held) and the surplus a shrink or clear has marked
# (draining), which is work still running ABOVE the cap and never replaced.


async def _seed_queue_cap(
    conn: asyncpg.Connection, schema: str, queue: str, cap: int | None
) -> None:
    """Write *cap* through the operator seam, which materialises its bucket."""
    await set_queue_max_concurrent(conn, queue, cap, schema=schema)


async def _hold_slots(
    conn: asyncpg.Connection, schema: str, queue: str, indices: list[int]
) -> None:
    """Mark slots of *queue*'s bucket as held by a live worker lease."""
    await conn.execute(
        f'UPDATE "{schema}".reservation_slots SET job_id = $1, held_by_worker_id = $2, '
        "acquired_at = clock_timestamp(), "
        "lease_expires_at = clock_timestamp() + interval '60 seconds' "
        "WHERE bucket_name = $3 AND slot_index = ANY($4::int[])",
        new_uuid(),
        new_uuid(),
        queue_concurrency_reservation_name(queue),
        indices,
    )


async def test_queue_overview_renders_the_cap_held_and_draining_counts(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A queue capped at 5 whose cap shrank to 3 while four slots were held
    shows the stored 3, the 4 slots in use, and the 2 surplus slots that are
    draining (held by jobs that started above the new cap)."""
    schema = module_pg_schema.schema_name
    await _seed_queue_cap(clean_pg_conn, schema, "capped-q", 5)
    await _hold_slots(clean_pg_conn, schema, "capped-q", [0, 1, 3, 4])
    await _seed_queue_cap(clean_pg_conn, schema, "capped-q", 3)

    html = await _render_queues_page(module_pg_pool, schema)

    assert queue_cap_cell_markup(3) in html, (
        "the cell must show the STORED cap, not the shrunk slot count or the old one"
    )
    assert "4 held" in html, "both surviving and draining holders are still capacity in use"
    badge = QUEUE_DRAINING_BADGE_RE.search(html)
    assert badge is not None and badge.group(1) == "2", (
        "the two slots held above the shrunken cap must render as draining, got: "
        f"{badge and badge.group(1)!r}"
    )


async def test_queue_overview_omits_the_draining_badge_when_none_is_marked(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A bucket inside its cap has no draining slots, so the badge must not
    render a zero an operator would read as a state to act on."""
    schema = module_pg_schema.schema_name
    await _seed_queue_cap(clean_pg_conn, schema, "within-q", 3)
    await _hold_slots(clean_pg_conn, schema, "within-q", [0])

    html = await _render_queues_page(module_pg_pool, schema)

    assert "3 held" not in html, "the cap value must never be rendered as a held count"
    assert "1 held" in html
    assert QUEUE_DRAINING_BADGE_RE.search(html) is None


async def test_queue_overview_renders_unlimited_and_a_cleared_caps_draining_count(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Clearing a cap leaves its holders running while their slots retire: the
    page must say unlimited AND still show the draining count, or an operator
    clearing a cap would watch work above it disappear from the page."""
    schema = module_pg_schema.schema_name
    await _seed_queue_cap(clean_pg_conn, schema, "cleared-q", 5)
    await _hold_slots(clean_pg_conn, schema, "cleared-q", [0, 4])
    await _seed_queue_cap(clean_pg_conn, schema, "cleared-q", None)

    html = await _render_queues_page(module_pg_pool, schema)

    assert "unlimited" in html
    badge = QUEUE_DRAINING_BADGE_RE.search(html)
    assert badge is not None and badge.group(1) == "2"


async def test_queue_overview_renders_unlimited_for_a_queue_without_a_stored_row(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A queue that has never been configured has no cap at all: the cell says
    unlimited rather than rendering an empty or zero cap."""
    schema = module_pg_schema.schema_name
    await _seed_pending_job(clean_pg_conn, schema, queue="uncapped-q")

    html = await _render_queues_page(module_pg_pool, schema)

    assert "uncapped-q" in html
    assert "unlimited" in html


async def test_queue_detail_cap_controls_carry_accessible_names(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The detail-page cap editor's submit buttons name the action and the
    queue, and the number field carries an associated label pre-filled with
    the stored cap and bounded by the practical ceiling, so the control is
    operable by keyboard and voice and cannot submit an over-ceiling value."""
    schema = module_pg_schema.schema_name
    await _seed_queue_cap(clean_pg_conn, schema, "capped-q", 3)
    app = _mutable_admin_app(module_pg_pool, schema, monkeypatch)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        html = (await client.get("/queues/capped-q")).text

    assert 'id="queue-capacity"' in html
    assert 'action="/queues/capped-q/max-concurrent"' in html
    assert 'aria-label="Set max concurrent for queue capped-q"' in html
    assert 'aria-label="Unlimited: remove the max concurrent cap from queue capped-q"' in html, (
        "each accessible name must start with its visible text (WCAG Label in Name) "
        "and name the queue"
    )
    assert 'for="cap-capped-q"' in html, (
        "the number field's label must be associated with it (for= matches the input id)"
    )
    assert 'id="cap-capped-q"' in html
    assert f'max="{MAX_QUEUE_MAX_CONCURRENT}"' in html
    assert 'value="3"' in html, "the field must start from the stored cap"


# ── queue cap: the POST /queues/{queue}/max-concurrent mutation ────────
#
# One transaction for the row, its slot bucket and its audit row (an audit
# failure rolls back all three), require_actions_enabled BEFORE validate_csrf,
# and every invalid input refused before a connection is checked out.


async def _stored_cap(conn: asyncpg.Connection, schema: str, queue: str) -> Any:
    return await conn.fetchval(
        f'SELECT max_concurrent FROM "{schema}".queues WHERE name = $1', queue
    )


async def _bucket_slots(conn: asyncpg.Connection, schema: str, queue: str) -> list[dict[str, Any]]:
    records = await conn.fetch(
        f'SELECT slot_index, job_id, draining FROM "{schema}".reservation_slots '
        "WHERE bucket_name = $1 ORDER BY slot_index",
        queue_concurrency_reservation_name(queue),
    )
    return [dict(r) for r in records]


async def test_set_max_concurrent_post_sets_the_cap_and_audits_it(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The cap write reaches the queues row AND materialises its slot bucket
    in the same request, and the audit row records the action and new cap."""
    schema = module_pg_schema.schema_name
    app = _mutable_admin_app(module_pg_pool, schema, monkeypatch)

    with structlog.testing.capture_logs() as captured:
        resp = await _post_with_csrf(
            app, "/queues/email/max-concurrent", {"action": "set", "max_concurrent": "4"}
        )

    assert resp.status_code == 303, resp.text
    assert resp.headers["location"] == "/queues/email", (
        "the POST must land the operator back on the queue's detail page, "
        "where the new cap and its occupancy are visible"
    )
    assert [e["event"] for e in captured if e.get("kind") == "admin_queue_set_max_concurrent"] == [
        "admin-queue-max-concurrent-set"
    ]
    assert await _stored_cap(clean_pg_conn, schema, "email") == 4
    slots = await _bucket_slots(clean_pg_conn, schema, "email")
    assert [int(s["slot_index"]) for s in slots] == [0, 1, 2, 3], (
        "the cap must arrive with its slot rows, or every dispatch on the queue denies"
    )
    assert [s["draining"] for s in slots] == [False, False, False, False]

    audit = await _audit_rows(clean_pg_conn, schema)
    assert [(r["action"], r["target_type"], r["target_id"]) for r in audit] == [
        (ACTION_QUEUE_SET_MAX_CONCURRENT, "queue", "email")
    ]
    detail = audit[0]["detail"]
    if isinstance(detail, str):
        detail = json.loads(detail)
    assert detail == {"max_concurrent": 4, "queue": "email"}


async def test_clear_max_concurrent_post_writes_null_and_drains_the_bucket(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Clear-to-unlimited stores NULL and drains the bucket: the free slots go,
    the held one stays marked so it can never be re-acquired, and the audit row
    records the uncapped state."""
    schema = module_pg_schema.schema_name
    await _seed_queue_cap(clean_pg_conn, schema, "email", 4)
    await _hold_slots(clean_pg_conn, schema, "email", [0])
    app = _mutable_admin_app(module_pg_pool, schema, monkeypatch)

    resp = await _post_with_csrf(app, "/queues/email/max-concurrent", {"action": "clear"})

    assert resp.status_code == 303, resp.text
    assert await _stored_cap(clean_pg_conn, schema, "email") is None
    slots = await _bucket_slots(clean_pg_conn, schema, "email")
    assert [(int(s["slot_index"]), s["draining"]) for s in slots] == [(0, True)], (
        "the free slots must go and the held one must stay marked, never acquirable again"
    )
    assert slots[0]["job_id"] is not None, "the running job keeps its slot until it finishes"

    audit = await _audit_rows(clean_pg_conn, schema)
    assert len(audit) == 1
    detail = audit[0]["detail"]
    if isinstance(detail, str):
        detail = json.loads(detail)
    assert detail == {"max_concurrent": None, "queue": "email"}


@pytest.mark.parametrize(
    "form",
    [
        pytest.param({"action": "set", "max_concurrent": "0"}, id="zero"),
        pytest.param({"action": "set", "max_concurrent": "-3"}, id="negative"),
        pytest.param({"action": "set", "max_concurrent": "abc"}, id="not-a-number"),
        pytest.param({"action": "set", "max_concurrent": ""}, id="empty"),
        pytest.param({"action": "set", "max_concurrent": "2.5"}, id="fraction"),
        pytest.param({"action": "set", "max_concurrent": "1_0"}, id="digit-separator"),
        pytest.param({"action": "set", "max_concurrent": "\u0663"}, id="non-ascii-digit"),
        pytest.param(
            {"action": "set", "max_concurrent": str(MAX_QUEUE_MAX_CONCURRENT + 1)},
            id="above-practical-ceiling",
        ),
        pytest.param({"action": "set", "max_concurrent": "9" * 5000}, id="over-int-limit"),
        pytest.param({"action": "set"}, id="missing-value"),
        pytest.param({"action": "grow", "max_concurrent": "3"}, id="unknown-action"),
        pytest.param({"max_concurrent": "3"}, id="missing-action"),
    ],
)
async def test_set_max_concurrent_post_rejects_an_invalid_form_before_writing(
    form: dict[str, str],
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cap that is not a whole number inside the practical leased-slot
    ceiling - and any form that does not say set-or-clear - is a 400 with
    zero database writes.

    ``over-int-limit`` is the case that must not become a 500: CPython refuses
    to convert a very long digit string, so the bound has to be checked before
    the conversion."""
    schema = module_pg_schema.schema_name
    app = _mutable_admin_app(module_pg_pool, schema, monkeypatch)

    resp = await _post_with_csrf(app, "/queues/email/max-concurrent", form)

    assert resp.status_code == 400, resp.text
    assert await clean_pg_conn.fetchval(f'SELECT count(*) FROM "{schema}".queues') == 0
    assert await clean_pg_conn.fetchval(f'SELECT count(*) FROM "{schema}".reservation_slots') == 0
    assert await _audit_rows(clean_pg_conn, schema) == []


async def test_set_max_concurrent_post_rejects_an_invalid_queue_name_before_checkout(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A name the rest of TaskQ rejects (':' is the reservation-namespace
    separator) is a 400 before the request checks out a database connection."""
    schema = module_pg_schema.schema_name
    app = _mutable_admin_app(module_pg_pool, schema, monkeypatch)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as client:
        await client.get("/queues")
        csrf_token = client.cookies.get("taskq_csrf_token", "")
        assert csrf_token

        # Force the router-wide clock-offset probe cold. Otherwise the CSRF
        # GET masks any checkout that runs before this route's own validation.
        app.state.taskq_db_clock_offset.expires_at = 0.0

        checkouts = 0

        def fail_checkout(self: Any) -> Any:
            nonlocal checkouts
            checkouts += 1
            raise AssertionError("an invalid queue name reached the database pool")

        from taskq.web._pool import BoundedPool

        monkeypatch.setattr(BoundedPool, "acquire", fail_checkout)
        resp = await client.post(
            "/queues/foo:eu/max-concurrent",
            data={"csrf_token": csrf_token, "action": "set", "max_concurrent": "3"},
        )

    assert checkouts == 0, "an invalid queue name reached the database pool before validation"
    assert resp.status_code == 400, resp.text
    assert "invalid queue name" in resp.text
    assert await clean_pg_conn.fetchval(f'SELECT count(*) FROM "{schema}".queues') == 0
    assert await clean_pg_conn.fetchval(f'SELECT count(*) FROM "{schema}".reservation_slots') == 0
    assert await _audit_rows(clean_pg_conn, schema) == []


async def test_set_max_concurrent_post_on_a_disabled_deployment_names_the_config(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """require_actions_enabled precedes validate_csrf: a disabled deployment
    answers the actionable configuration message even for a POST with no CSRF
    token at all, instead of a CSRF error that reads as a bug."""
    schema = module_pg_schema.schema_name
    app = _mutable_admin_app(module_pg_pool, schema, monkeypatch, admin_actions_enabled=False)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as client:
        resp = await client.post(
            "/queues/email/max-concurrent", data={"action": "set", "max_concurrent": "4"}
        )

    assert resp.status_code == 403
    assert _ACTIONS_DISABLED_DETAIL in resp.text


async def test_set_max_concurrent_post_without_a_csrf_token_is_refused(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The synchronizer token still guards the route when actions are on, and a
    refused request leaves the stored cap and its bucket untouched."""
    schema = module_pg_schema.schema_name
    await _seed_queue_cap(clean_pg_conn, schema, "email", 2)
    app = _mutable_admin_app(module_pg_pool, schema, monkeypatch)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as client:
        await client.get("/queues")
        resp = await client.post(
            "/queues/email/max-concurrent", data={"action": "set", "max_concurrent": "7"}
        )

    assert resp.status_code == 403
    assert "CSRF" in resp.text
    assert await _stored_cap(clean_pg_conn, schema, "email") == 2
    assert len(await _bucket_slots(clean_pg_conn, schema, "email")) == 2


async def test_set_max_concurrent_post_rolls_back_the_row_and_the_bucket_together(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An audit failure must leave neither the new cap nor its slot rows: the
    two writes share the transaction the audit row fails to commit."""
    schema = module_pg_schema.schema_name
    await _seed_queue_cap(clean_pg_conn, schema, "email", 2)
    app = _mutable_admin_app(module_pg_pool, schema, monkeypatch)

    async with _audit_table_unavailable(clean_pg_conn, schema):
        with pytest.raises(asyncpg.UndefinedTableError):
            await _post_with_csrf(
                app, "/queues/email/max-concurrent", {"action": "set", "max_concurrent": "7"}
            )

        assert await _stored_cap(clean_pg_conn, schema, "email") == 2, (
            "the cap change survived its failed audit transaction"
        )
        assert len(await _bucket_slots(clean_pg_conn, schema, "email")) == 2, (
            "the slot bucket survived its failed audit transaction"
        )


async def test_cap_editor_lives_on_non_polling_queue_detail_and_overview_links_to_it(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The overview keeps live auto-refresh with read-only capacity plus an
    Edit link, while the queue detail page owns the cap editor with auto-refresh
    suppressed so typing is never wiped mid-edit."""
    schema = module_pg_schema.schema_name
    await _seed_queue_cap(clean_pg_conn, schema, "capped-q", 5)
    await _hold_slots(clean_pg_conn, schema, "capped-q", [0, 1, 3, 4])
    await _seed_queue_cap(clean_pg_conn, schema, "capped-q", 3)
    await _seed_pending_job(clean_pg_conn, schema, queue="uncapped-q")
    app = _mutable_admin_app(module_pg_pool, schema, monkeypatch)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        overview = await client.get("/queues")
        detail = await client.get("/queues/capped-q")

    assert overview.status_code == 200
    assert '<meta http-equiv="refresh"' in overview.text, (
        "the overview page must retain live auto-refresh in polling mode"
    )
    assert 'action="/queues/capped-q/max-concurrent"' not in overview.text, (
        "the editable cap form must not live inside the auto-refreshed overview table"
    )
    assert "/queues/capped-q#queue-capacity" in overview.text, (
        "the overview must link operators to the queue detail capacity editor"
    )
    assert "unlimited" in overview.text
    assert '<span class="text-xs text-slate-400">unlimited</span>' not in overview.text, (
        "the unlimited state label must meet normal-text contrast, not use text-slate-400"
    )

    assert detail.status_code == 200
    assert 'http-equiv="refresh"' not in detail.text, (
        "queue detail carries the cap editor and must suppress meta refresh"
    )
    assert 'id="queue-capacity"' in detail.text
    assert 'action="/queues/capped-q/max-concurrent"' in detail.text
    assert 'max="10000"' in detail.text
    assert "4 held" in detail.text
    badge = QUEUE_DRAINING_BADGE_RE.search(detail.text)
    assert badge is not None and badge.group(1) == "2"
