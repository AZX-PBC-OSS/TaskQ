"""Behavioural tests for the admin UI dead-letter pages and mutations.

Real-PostgreSQL tier: the list/detail reads, the single and bulk mutations,
their audit rows, and the post-commit degradation path run through the real
router over a migrated schema, so the reads and writes are the ones production
issues. The backend-contract tier scripts one documented ``RedriveOutcome`` at
a time (the Backend is the database port, a true external boundary) and proves
the route maps every refusal onto a truthful conflict rather than a success.
"""

from __future__ import annotations

import asyncio
import html as html_module
import json
import re
import shlex
import time
from datetime import UTC, datetime, timedelta
from html.parser import HTMLParser
from types import SimpleNamespace
from typing import Any, NoReturn, cast
from urllib.parse import urlencode
from uuid import UUID

import asyncpg
import httpx
import pytest
import structlog.testing

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from fastapi import FastAPI  # Why: importorskip guard must precede.

from taskq import TaskQ
from taskq._ids import new_uuid
from taskq.audit import ACTION_DLQ_DISCARD, ACTION_DLQ_REDRIVE
from taskq.backend.clock import SystemClock
from taskq.dlq import (
    DeadLetterEntry,
    DeadLetterFilter,
    DiscardBatchResult,
    RedriveBatchResult,
    RedriveOutcome,
    RedriveStatus,
)
from taskq.testing import InMemoryBackend
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.web.admin import create_router, setup_admin_state
from taskq.web.admin._factory import get_admin_pool, get_backend, get_read_backend
from taskq.worker._leader_shared import prune_terminal_jobs
from tests._dlq_fixtures import (
    enqueue_and_claim,
    ensure_worker,
    failed_job,
    fresh_worker_id,
    stamp_terminal_status,
)

from . import StubBackend
from ._fixtures import (
    AlwaysExhaustedPool,
    FailAfterNCheckoutsPool,
    admin_app,
    admin_client,
    admin_csrf_token,
    legacy_wired_admin_app,
    postgres_backend_for_pool,
)
from ._fixtures import admin_audit_rows as _audit_rows

pytestmark = [pytest.mark.fastapi]

_OPEN_ENTRY_LIMIT = 1000


# ── helpers: requests (app/client/token construction is shared) ─────────


def _enable_redrive(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE", "true")


async def _post(
    app: FastAPI,
    url: str,
    data: dict[str, str],
    *,
    token: str,
) -> httpx.Response:
    async with admin_client(app) as client:
        client.cookies.set("taskq_csrf_token", token)
        return await client.post(url, data={"csrf_token": token, **data})


async def _post_without_csrf(app: FastAPI, url: str) -> httpx.Response:
    """A browser POST with no token at all (no cookie, no form field)."""
    async with admin_client(app) as client:
        return await client.post(url)


async def _get(app: FastAPI, url: str) -> httpx.Response:
    async with admin_client(app) as client:
        return await client.get(url)


# ── helpers: schema seeding and assertions ──────────────────────────────


async def _insert_entry(
    conn: asyncpg.Connection,
    schema: str,
    *,
    source_job_id: UUID | None = None,
    actor: str = "test_actor",
    queue: str = "default",
    error_class: str | None = "ValueError",
    dlq_reason: str = "failed",
    owner_kind: str = "vanilla",
    flow_id: str | None = None,
    step_key: str | None = None,
    entered_at: datetime | None = None,
) -> UUID:
    """Seed one episode row directly.

    The capture trigger's own path is pinned by the DLQ trigger suite; these
    tests need episodes whose *display and targeting* columns vary, which the
    trigger derives from a job's history rather than taking as input.
    """
    return await conn.fetchval(
        f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; every value is $N-bound.
        "(source_job_id, source_attempt, source_finished_at, actor, queue, error_class, "
        "original_status, dlq_reason, owner_kind, flow_id, step_key, entered_at) "
        "VALUES ($1, 1, clock_timestamp(), $2, $3, $4, 'failed', $5, $6, $7, $8, "
        "COALESCE($9::timestamptz, clock_timestamp())) "
        "RETURNING dead_letter_id",
        source_job_id or new_uuid(),
        actor,
        queue,
        error_class,
        dlq_reason,
        owner_kind,
        flow_id,
        step_key,
        entered_at,
    )


async def _open_entries(backend: Any) -> list[DeadLetterEntry]:
    page = await backend.list_dead_letters(DeadLetterFilter(), limit=_OPEN_ENTRY_LIMIT)
    return list(page.entries)


async def _seed_failed_episode(backend: Any) -> DeadLetterEntry:
    """Create one failed job through the real writers; return its open episode."""
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await failed_job(backend, worker_id)
    [entry] = await _open_entries(backend)
    return entry


def _audit_detail(row: asyncpg.Record) -> dict[str, Any]:
    payload = json.loads(row["detail"])
    assert isinstance(payload, dict)
    return payload


class _FormHiddenInputFinder(HTMLParser):
    """Collect hidden input values from forms matching *target_action*."""

    def __init__(self, target_action: str) -> None:
        super().__init__()
        self._target_action = target_action
        self._in_matching_form = False
        self.hidden_inputs: dict[str, str] = {}

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attr_map = dict(attrs)
        if tag == "form":
            method = (attr_map.get("method") or "").lower()
            self._in_matching_form = method == "post" and attr_map.get("action") == (
                self._target_action
            )
            return
        if self._in_matching_form and tag == "input" and attr_map.get("type") == "hidden":
            name = attr_map.get("name")
            value = attr_map.get("value")
            if name is not None and value is not None:
                self.hidden_inputs[name] = value

    def handle_endtag(self, tag: str) -> None:
        if tag == "form":
            self._in_matching_form = False


def _form_hidden_inputs(body: str, action: str) -> dict[str, str]:
    parser = _FormHiddenInputFinder(action)
    parser.feed(body)
    return parser.hidden_inputs


class _LinkHrefFinder(HTMLParser):
    """Collect ``href`` attributes of ``<a>`` elements whose text matches *target_text*."""

    def __init__(self, target_text: str) -> None:
        super().__init__()
        self._target_text = target_text
        self._current_href: str | None = None
        self._chunks: list[str] = []
        self.hrefs: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "a":
            self._current_href = dict(attrs).get("href")
            self._chunks = []

    def handle_data(self, data: str) -> None:
        if self._current_href is not None:
            self._chunks.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag == "a" and self._current_href is not None:
            if "".join(self._chunks).strip() == self._target_text:
                self.hrefs.append(self._current_href)
            self._current_href = None
            self._chunks = []


def _link_href_by_text(body: str, text: str) -> str:
    parser = _LinkHrefFinder(text)
    parser.feed(body)
    assert len(parser.hrefs) == 1, f"expected 1 link named {text!r}, found {parser.hrefs!r}"
    return parser.hrefs[0]


# ── audit vocabulary ────────────────────────────────────────────────────


def test_dlq_audit_vocabulary_is_canonical_and_reexported() -> None:
    """The deps-free canonical constants and the admin shim's re-exports are
    the same objects: an audit query written against one spelling finds the
    rows every writer in the process produced."""
    import taskq.audit as audit_core
    import taskq.web.admin._audit as audit_shim

    assert audit_core.ACTION_DLQ_REDRIVE == "dlq.redrive"
    assert audit_core.ACTION_DLQ_DISCARD == "dlq.discard"
    assert audit_core.TARGET_TYPE_DEAD_LETTER == "dead_letter"
    assert audit_shim.ACTION_DLQ_REDRIVE == audit_core.ACTION_DLQ_REDRIVE
    assert audit_shim.ACTION_DLQ_DISCARD == audit_core.ACTION_DLQ_DISCARD
    assert audit_shim.TARGET_TYPE_DEAD_LETTER == audit_core.TARGET_TYPE_DEAD_LETTER


# ── detail template: legacy source-row masking ──────────────────────────


def _render_dead_letter_detail(stub_pool: object, source: dict[str, Any] | None) -> str:
    """Render the detail template over one open episode and its source row.

    The route hands the template the source row un-truncated, so the
    template's own 1000-character slice is the seam these tests pin. Context
    keys mirror the route's render call.
    """
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    template = bundle.templates.get_template("dead_letter_detail.html")
    return template.render(
        entry=DeadLetterEntry(
            dead_letter_id=UUID("018f2f70-0000-7000-8000-000000000001"),
            source_job_id=new_uuid(),
            source_attempt=3,
            source_finished_at=datetime(2026, 12, 1, tzinfo=UTC),
            actor="sync_data",
            queue="default",
            error_class="RuntimeError",
            original_status="failed",
            dlq_reason="retries_exhausted",
            owner_kind="vanilla",
            flow_id=None,
            step_key=None,
            has_batch_id=False,
            entered_at=datetime(2026, 12, 1, 12, 0, tzinfo=UTC),
            state="open",
        ),
        source=source,
        source_unavailable=False,
        workflow_retry_command=None,
        dlq_installed=True,
        dlq_not_installed_text="The dead-letter queue is not installed.",
        csrf_token="token",
        new_request_id=lambda: "01900000-0000-7000-8000-0000000000ff",
        admin_actions_enabled=False,
        dlq_redrive_enabled=False,
        backend_configured=True,
        realtime_mode="none",
        mode_label="None",
        suppress_refresh=True,
    )


def _detail_source(**overrides: Any) -> dict[str, Any]:
    """The source-job mapping the detail template's Source card reads."""
    row: dict[str, Any] = {
        "id": "01900000-0000-7000-8000-0000000000aa",
        "actor": "sync_data",
        "queue": "default",
        "status": "failed",
        "archived": False,
        "attempt": 3,
        "max_attempts": 3,
        "retry_kind": "transient",
        "error_class": "RuntimeError",
        "finished_at": "2026-12-01T00:00:10+00:00",
        "error_message": None,
    }
    row.update(overrides)
    return row


def test_dead_letter_detail_masks_legacy_source_error_message_around_the_slice(
    stub_pool: object,
) -> None:
    """A legacy source ``error_message`` credential is masked BEFORE the
    template's 1000-character slice: the raw cut would split the password
    from its '@' delimiter and ship it, with no anchor left to mask on."""
    secret = "dlq-straddle-secret-99"
    dsn = f"postgresql://svc:{secret}@db.internal/app"
    # Position the DSN so the slice cut falls exactly between the password
    # and its '@', while the masked DSN fits inside the kept 1000 characters.
    head = "M" * (1000 - len("postgresql://svc:") - len(secret))
    message = f"{head}{dsn}" + "M" * 200
    assert message[:1000].endswith(secret)
    assert len(head) + len("postgresql://svc:***@db.internal/app") <= 1000

    html = _render_dead_letter_detail(stub_pool, _detail_source(error_message=message))

    assert secret not in html
    assert "postgresql://svc:***@db.internal/app" in html


def test_dead_letter_detail_renders_a_dash_for_a_missing_source_error_message(
    stub_pool: object,
) -> None:
    """A source row with no error message renders the em-dash placeholder,
    not an empty cell or the string "None"."""
    html = _render_dead_letter_detail(stub_pool, _detail_source(error_message=None))

    dd = re.search(
        r'<dd class="font-mono text-xs whitespace-pre-wrap break-all">(.*?)</dd>', html, re.DOTALL
    )
    assert dd is not None
    assert dd.group(1) == "—"


# ── list page ───────────────────────────────────────────────────────────


async def test_list_renders_open_entries_with_db_clock_age_and_links(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    source = new_uuid()
    older = await _insert_entry(
        clean_pg_conn,
        schema,
        source_job_id=source,
        actor="send_email",
        queue="email",
        error_class="ValueError",
        dlq_reason="poison",
        entered_at=datetime.now(UTC) - timedelta(hours=2),
    )
    newer = await _insert_entry(clean_pg_conn, schema, actor="sync_data", queue="sync")

    resp = await _get(admin_app(module_pg_pool, schema), "/dead-letters")

    assert resp.status_code == 200
    body = resp.text
    # Newest first, both episodes present.
    assert body.index(str(newer)) < body.index(str(older))
    for text in ("poison", "send_email", "email", "ValueError", "sync_data"):
        assert text in body
    assert f"/jobs/{source}" in body
    assert "hours ago" in body  # the DB-clock age, not a Python-clock subtraction


async def test_list_filters_narrow_the_open_set(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    wanted = await _insert_entry(
        clean_pg_conn,
        schema,
        actor="wanted",
        queue="wanted_queue",
        error_class="PayloadValidationError",
        dlq_reason="poison",
        owner_kind="workflow_node",
        flow_id="flow-1",
        step_key="charge",
    )
    unwanted = await _insert_entry(clean_pg_conn, schema, actor="other", queue="other_queue")

    app = admin_app(module_pg_pool, schema)
    for query in (
        "actor=wanted",
        "queue=wanted_queue",
        "error_class=PayloadValidationError",
        "dlq_reason=poison",
        "owner_kind=workflow_node",
    ):
        resp = await _get(app, f"/dead-letters?{query}")
        assert resp.status_code == 200, query
        assert str(wanted) in resp.text, query
        assert str(unwanted) not in resp.text, query


async def test_list_paginates_with_the_keyset_cursor_link(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    base = datetime.now(UTC)
    ids = [
        await _insert_entry(clean_pg_conn, schema, entered_at=base + timedelta(seconds=n))
        for n in range(3)
    ]

    first = await _get(admin_app(module_pg_pool, schema), "/dead-letters?limit=2")
    assert first.status_code == 200
    assert str(ids[2]) in first.text and str(ids[1]) in first.text
    assert "Next page" in first.text

    match = re.search(r'href="([^"]*cursor=[^"]*)"', first.text)
    assert match is not None, first.text
    next_url = html_module.unescape(match.group(1))

    second = await _get(admin_app(module_pg_pool, schema), next_url)
    assert second.status_code == 200
    assert str(ids[0]) in second.text
    assert str(ids[2]) not in second.text


async def test_list_refuses_undeclared_and_invalid_filters(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    app = admin_app(module_pg_pool, module_pg_schema.schema_name)

    typo = await _get(app, "/dead-letters?actr=send_email")
    assert typo.status_code == 400
    assert "actr" in typo.text

    invalid_enum = await _get(app, "/dead-letters?dlq_reason=exploded")
    assert invalid_enum.status_code == 400
    assert "dlq_reason" in invalid_enum.text

    oversized = await _get(app, "/dead-letters?limit=100000")
    assert oversized.status_code == 400
    assert "limit" in oversized.text

    naive_cursor = "2026-01-01T00:00:00|018f2f70-0000-7000-8000-000000000000"
    malformed_cursor = await _get(app, f"/dead-letters?cursor={naive_cursor}")
    assert malformed_cursor.status_code == 400
    assert "offset is required" in malformed_cursor.text

    for overflow_ts in (
        "0001-01-01T00:00:00+05:30",
        "9999-12-31T23:59:59-05:00",
    ):
        overflow_cursor = f"{overflow_ts}|018f2f70-0000-7000-8000-000000000000"
        overflow_resp = await _get(app, "/dead-letters?" + urlencode({"cursor": overflow_cursor}))
        assert overflow_resp.status_code == 400, (
            f"overflowing cursor {overflow_cursor!r} returned {overflow_resp.status_code}"
        )

    valid_offset_cursor = "2026-01-01T05:30:00+05:30|018f2f70-0000-7000-8000-000000000000"
    valid_resp = await _get(app, "/dead-letters?" + urlencode({"cursor": valid_offset_cursor}))
    assert valid_resp.status_code == 200


async def test_read_pages_render_with_a_configured_backend(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """An embedded deployment supplying ``backend=`` renders the list and detail
    pages for seeded episodes (bounded read-adapter routing is pinned by
    ``test_read_pages_with_postgres_backend_or_client_bound_checkouts_on_saturated_pool``)."""
    backend = clean_jobs_app.backend
    entry = await _seed_failed_episode(backend)
    app = admin_app(module_pg_pool, module_pg_schema.schema_name, backend=backend)

    listing = await _get(app, "/dead-letters")
    detail = await _get(app, f"/dead-letters/{entry.dead_letter_id}")

    assert listing.status_code == 200
    assert str(entry.dead_letter_id) in listing.text
    assert detail.status_code == 200
    assert f"/jobs/{entry.source_job_id}" in detail.text


async def test_standalone_read_pages_hide_unavailable_mutation_controls(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Standalone reads work, but their backend-mediated writes must not be advertised."""
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    entry_id = await _insert_entry(clean_pg_conn, schema)
    app = admin_app(module_pg_pool, schema)

    listing = await _get(app, "/dead-letters")
    detail = await _get(app, f"/dead-letters/{entry_id}")

    for response in (listing, detail):
        assert response.status_code == 200
        assert str(entry_id) in response.text
        assert 'method="post" action="/dead-letters' not in response.text
        assert "Redrive dead letter" not in response.text
        assert "Discard dead letter" not in response.text
    assert "Bulk actions" not in listing.text


async def test_read_pages_follow_a_rotated_admin_pool(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The pool-backed adapter resolves the app's current pool per checkout.

    ``taskq ui serve`` swaps ``app.state.taskq_pg_pool`` on a credential rotation; an
    adapter that captured its construction-time pool would then read from a
    closed one. Swapping the pool and closing the original proves the adapter
    follows.
    """
    schema = module_pg_schema.schema_name
    first_pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=2)
    rotated_pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=2)
    try:
        app = admin_app(first_pool, schema)
        assert (await _get(app, "/dead-letters")).status_code == 200

        app.state.taskq_pg_pool = rotated_pool
        await first_pool.close()

        resp = await _get(app, "/dead-letters")
        assert resp.status_code == 200
    finally:
        await rotated_pool.close()


async def test_standalone_read_pages_answer_503_when_pool_checkout_fails(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Pool-backed reads keep the admin's bounded-checkout failure contract."""
    app = admin_app(module_pg_pool, module_pg_schema.schema_name)
    exhausted = AlwaysExhaustedPool()
    app.state.taskq_pg_pool = exhausted

    resp = await _get(app, "/dead-letters")

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "2"
    assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in resp.json()["detail"]
    assert exhausted.timeouts
    assert set(exhausted.timeouts) == {5.0}


async def test_read_pages_degrade_cleanly_when_the_schema_is_absent(
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A brand-new database with no TaskQ schema is also a not-installed
    deployment, not an internal server error."""
    from taskq._ids import new_base62

    schema = f"dla_absent_{new_base62()}".lower()
    app = admin_app(module_pg_pool, schema)

    listing = await _get(app, "/dead-letters")
    detail = await _get(app, f"/dead-letters/{new_uuid()}")

    assert listing.status_code == 200
    assert "taskq migrate up" in listing.text
    assert detail.status_code == 200
    assert "taskq migrate up" in detail.text


async def test_read_pages_degrade_cleanly_before_the_dlq_migration(
    pg_dsn: str,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A schema the DLQ migration has not reached renders the not-installed
    notice instead of a 500, as the schedules page does for cron_schedules."""
    from taskq._ids import new_base62
    from taskq.migrate import apply_pending

    schema = f"dla_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await apply_pending(conn, schema=schema, target="01.00.47_01")
    finally:
        await conn.close()

    app = admin_app(module_pg_pool, schema)
    try:
        listing = await _get(app, "/dead-letters")
        detail = await _get(app, f"/dead-letters/{new_uuid()}")
        assert listing.status_code == 200
        assert "taskq migrate up" in listing.text
        assert detail.status_code == 200
        assert "taskq migrate up" in detail.text
    finally:
        drop_conn = await asyncpg.connect(pg_dsn)
        try:
            await drop_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await drop_conn.close()


# ── detail page ─────────────────────────────────────────────────────────


async def test_detail_renders_open_episode_and_its_source(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    backend = clean_jobs_app.backend
    entry = await _seed_failed_episode(backend)

    resp = await _get(
        admin_app(module_pg_pool, module_pg_schema.schema_name),
        f"/dead-letters/{entry.dead_letter_id}",
    )

    assert resp.status_code == 200
    body = resp.text
    assert f"/jobs/{entry.source_job_id}" in body
    assert "open" in body
    assert "ValueError" in body
    assert "source_unavailable" not in body


async def test_vanilla_flow_metadata_does_not_render_a_workflow_link(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A vanilla job may carry coincidental ``metadata.flow_id``; it is not a run node."""
    schema = module_pg_schema.schema_name
    flow_id = "user-supplied-flow-reference"
    entry_id = await _insert_entry(
        clean_pg_conn,
        schema,
        owner_kind="vanilla",
        flow_id=flow_id,
    )
    app = admin_app(module_pg_pool, schema)

    listing = await _get(app, "/dead-letters")
    detail = await _get(app, f"/dead-letters/{entry_id}")

    assert listing.status_code == 200
    assert detail.status_code == 200
    assert f"/workflows/{flow_id}" not in listing.text
    assert f"/workflows/{flow_id}" not in detail.text


@pytest.mark.parametrize(
    ("router_kwargs", "run_link_expected"),
    [
        pytest.param({}, True, id="workflow-surface-enabled"),
        pytest.param({"enable_workflows": False}, False, id="workflow-surface-disabled"),
    ],
)
async def test_read_pages_render_shell_safe_workflow_retry_guidance(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    router_kwargs: dict[str, object],
    run_link_expected: bool,
) -> None:
    """Both pages name the run a workflow-owned episode belongs to and offer
    its shell-safe retry command; the run is a link only while the deployment
    serves the workflow surface (a disabled mount registers no /workflows
    page, so a link there would be a dead end)."""
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    flow_id = str(new_uuid())
    step_key = "charge card"
    job_id = await enqueue_and_claim(
        backend, worker_id, metadata={"flow_id": flow_id}, fairness_key=flow_id
    )
    async with module_pg_pool.acquire() as conn:
        await stamp_terminal_status(conn, schema, job_id, step_key=step_key)
    [entry] = await _open_entries(backend)
    app = admin_app(module_pg_pool, schema, **router_kwargs)

    listing = await _get(app, "/dead-letters")
    detail = await _get(app, f"/dead-letters/{entry.dead_letter_id}")

    command = f"taskq flows retry {flow_id} '{step_key}'"
    for resp in (listing, detail):
        assert resp.status_code == 200
        assert flow_id in resp.text
        assert (f"/workflows/{flow_id}" in resp.text) is run_link_expected
        assert command in html_module.unescape(resp.text)
    assert shlex.split(command) == ["taskq", "flows", "retry", flow_id, step_key]


async def test_detail_renders_a_redriven_episode_with_the_clone_link(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    backend = clean_jobs_app.backend
    entry = await _seed_failed_episode(backend)
    outcome = await backend.redrive_dead_letter(entry.dead_letter_id)
    assert outcome.redriven_job_id is not None

    resp = await _get(
        admin_app(module_pg_pool, module_pg_schema.schema_name),
        f"/dead-letters/{entry.dead_letter_id}",
    )

    assert resp.status_code == 200
    assert "Redriven" in resp.text
    assert f"/jobs/{outcome.redriven_job_id}" in resp.text


async def test_detail_reads_an_archived_source(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    entry = await _seed_failed_episode(backend)
    async with module_pg_pool.acquire() as conn:
        archived = await prune_terminal_jobs(
            conn,
            retention_per_status={"failed": timedelta(0)},
            archive_retention=timedelta(days=30),
            schema=schema,
        )
    assert archived.archived >= 1

    resp = await _get(admin_app(module_pg_pool, schema), f"/dead-letters/{entry.dead_letter_id}")

    assert resp.status_code == 200
    assert "archived" in resp.text
    assert f"/jobs/{entry.source_job_id}" in resp.text


async def test_detail_flags_a_purged_source(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    entry_id = await _insert_entry(clean_pg_conn, schema, source_job_id=new_uuid())

    resp = await _get(admin_app(module_pg_pool, schema), f"/dead-letters/{entry_id}")

    assert resp.status_code == 200
    assert "source_unavailable" in resp.text
    assert "jobs_archive" in resp.text


async def test_detail_purged_closed_episode_does_not_offer_discard(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    entry_id = await _insert_entry(clean_pg_conn, schema, source_job_id=new_uuid())
    await clean_pg_conn.execute(
        f'UPDATE "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; no values are interpolated.
        "SET state = 'discarded', closed_at = clock_timestamp(), close_reason = 'obsolete' "
        "WHERE dead_letter_id = $1",
        entry_id,
    )

    resp = await _get(admin_app(module_pg_pool, schema), f"/dead-letters/{entry_id}")

    assert resp.status_code == 200
    assert "source_unavailable" in resp.text
    assert "This episode is already closed" in resp.text
    assert "Discard it to close it" not in resp.text


async def test_detail_returns_404_for_a_missing_episode(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    resp = await _get(
        admin_app(module_pg_pool, module_pg_schema.schema_name), f"/dead-letters/{new_uuid()}"
    )
    assert resp.status_code == 404


# ── fail-closed gates ───────────────────────────────────────────────────


# Every mutation route, as a URL template taking the episode id. The two bulk
# routes ignore the id; naming it keeps one table for all four.
_MUTATION_URLS: tuple[str, ...] = (
    "/dead-letters/{entry_id}/redrive",
    "/dead-letters/{entry_id}/discard",
    "/dead-letters/redrive",
    "/dead-letters/discard",
)
_REDRIVE_URLS: tuple[str, ...] = (_MUTATION_URLS[0], _MUTATION_URLS[2])


@pytest.mark.parametrize("url_template", _MUTATION_URLS)
async def test_actions_gate_precedes_csrf_on_every_mutation(
    url_template: str,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A disabled deployment answers the config message even with no token:
    the actions gate runs before CSRF on every mutation route."""
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "false")
    app = admin_app(module_pg_pool, module_pg_schema.schema_name)

    resp = await _post_without_csrf(app, url_template.format(entry_id=new_uuid()))

    assert resp.status_code == 403
    detail = resp.json()["detail"]
    assert "TASKQ_ADMIN_ACTIONS_ENABLED" in detail
    assert "CSRF" not in detail


@pytest.mark.parametrize("url_template", _REDRIVE_URLS)
async def test_redrive_knob_gate_precedes_csrf_on_both_redrive_routes(
    url_template: str,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The shipped redrive default is off: both redrive routes refuse on the
    knob before CSRF, and the refusal names the knob."""
    monkeypatch.delenv("TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE", raising=False)
    app = admin_app(module_pg_pool, module_pg_schema.schema_name)

    resp = await _post_without_csrf(app, url_template.format(entry_id=new_uuid()))

    assert resp.status_code == 403
    detail = resp.json()["detail"]
    assert "TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE" in detail
    assert "CSRF" not in detail


async def test_redrive_requires_csrf_once_both_gates_are_on(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _enable_redrive(monkeypatch)
    entry_id = new_uuid()
    app = admin_app(module_pg_pool, module_pg_schema.schema_name)

    resp = await _post_without_csrf(app, f"/dead-letters/{entry_id}/redrive")

    assert resp.status_code == 403
    assert "CSRF" in resp.json()["detail"]


async def test_discard_is_not_gated_by_the_redrive_knob(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The redrive opt-in is off, yet discard reaches the CSRF gate: closing an
    episode never re-runs work, so the shared actions gate is its only gate."""
    entry_id = new_uuid()
    app = admin_app(module_pg_pool, module_pg_schema.schema_name)

    resp = await _post_without_csrf(app, f"/dead-letters/{entry_id}/discard")

    assert resp.status_code == 403
    assert "CSRF" in resp.json()["detail"]


@pytest.mark.parametrize(
    ("redrive_enabled", "expect_redrive"),
    [(False, False), (True, True)],
    ids=("default-off", "knob-on"),
)
async def test_redrive_banner_and_controls_follow_the_knob(
    redrive_enabled: bool,
    expect_redrive: bool,
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The shipped redrive default hides both the row/detail and the bulk
    redrive controls behind the banner, while discard -- gated only by the
    shared actions knob -- stays available on the same page."""
    if redrive_enabled:
        _enable_redrive(monkeypatch)
    else:
        monkeypatch.delenv("TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE", raising=False)
    schema = module_pg_schema.schema_name
    backend = clean_jobs_app.backend
    entry = await _seed_failed_episode(backend)
    app = admin_app(module_pg_pool, schema, backend=backend)

    listing = await _get(app, "/dead-letters")
    detail = await _get(app, f"/dead-letters/{entry.dead_letter_id}")
    assert listing.status_code == 200
    assert detail.status_code == 200

    for label, resp in (("list", listing), ("detail", detail)):
        banner_shown = "Dead-letter redrive is disabled on this deployment" in resp.text
        assert banner_shown is not expect_redrive, label
        redrive_control = f'action="/dead-letters/{entry.dead_letter_id}/redrive"' in resp.text
        assert redrive_control is expect_redrive, label
        assert f'action="/dead-letters/{entry.dead_letter_id}/discard"' in resp.text, label

    assert ('action="/dead-letters/redrive"' in listing.text) is expect_redrive
    assert 'action="/dead-letters/discard"' in listing.text


async def test_bulk_forms_use_the_documented_default_limit(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The rendered bulk forms default to the bulk bound (100), not the
    smaller default used for the GET page (50)."""
    _enable_redrive(monkeypatch)
    backend = clean_jobs_app.backend
    await _seed_failed_episode(backend)
    app = admin_app(module_pg_pool, module_pg_schema.schema_name, backend=backend)

    resp = await _get(app, "/dead-letters")

    assert resp.status_code == 200
    assert _form_hidden_inputs(resp.text, "/dead-letters/redrive")["limit"] == "100"
    assert _form_hidden_inputs(resp.text, "/dead-letters/discard")["limit"] == "100"


async def test_mutations_return_503_when_no_backend_is_configured(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    token = await admin_csrf_token(module_pg_pool, schema)
    entry_id = new_uuid()
    app = admin_app(module_pg_pool, schema)

    for url, data in (
        (f"/dead-letters/{entry_id}/redrive", {}),
        (f"/dead-letters/{entry_id}/discard", {"reason": "obsolete"}),
        ("/dead-letters/redrive", {"confirm_all_open": "on"}),
        ("/dead-letters/discard", {"confirm_all_open": "on", "reason": "obsolete"}),
    ):
        resp = await _post(app, url, data, token=token)
        assert resp.status_code == 503, url


# ── bulk target contract ────────────────────────────────────────────────


async def test_bulk_target_refusals_never_invoke_the_backend(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    token = await admin_csrf_token(module_pg_pool, schema)
    backend = StubBackend()
    app = admin_app(module_pg_pool, schema, backend=backend)

    empty = await _post(app, "/dead-letters/redrive", {}, token=token)
    assert empty.status_code == 400
    assert "must name its target" in empty.json()["detail"]

    typo = await _post(app, "/dead-letters/redrive", {"dlq_reasons": "poison"}, token=token)
    assert typo.status_code == 400
    assert "dlq_reasons" in typo.json()["detail"]

    oversized = await _post(
        app, "/dead-letters/redrive", {"confirm_all_open": "on", "limit": "100000"}, token=token
    )
    assert oversized.status_code == 400
    assert "limit" in oversized.json()["detail"]

    discard_typo = await _post(
        app,
        "/dead-letters/discard",
        {"reason": "obsolete", "actr": "x"},
        token=token,
    )
    assert discard_typo.status_code == 400
    assert "actr" in discard_typo.json()["detail"]

    assert backend.redrive_dead_letters_calls == []
    assert backend.discard_dead_letters_calls == []


# ── host form fields on the strict bulk allowlists ──────────────────────

_HOST_FORM_FIELD = "host_csrf_token"
_HOST_FORM_FIELD_VALUE = "host-token-3f9c72"

#: The two strict bulk mutations, with the fields each operation requires.
_BULK_REQUESTS: tuple[tuple[str, str, dict[str, str]], ...] = (
    ("/dead-letters/redrive", ACTION_DLQ_REDRIVE, {"confirm_all_open": "on"}),
    (
        "/dead-letters/discard",
        ACTION_DLQ_DISCARD,
        {"confirm_all_open": "on", "reason": "obsolete"},
    ),
)


@pytest.mark.parametrize(
    ("url", "action", "data"),
    _BULK_REQUESTS,
    ids=("redrive", "discard"),
)
async def test_a_host_form_field_is_refused_unless_the_router_declares_it(
    url: str,
    action: str,
    data: dict[str, str],
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The strict allowlist stays the default: a field the router was not told
    about is refused before anything is written."""
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    await _seed_failed_episode(clean_jobs_app.backend)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)

    resp = await _post(app, url, {**data, _HOST_FORM_FIELD: _HOST_FORM_FIELD_VALUE}, token=token)

    assert resp.status_code == 400
    detail = resp.json()["detail"]
    assert _HOST_FORM_FIELD in detail
    assert _HOST_FORM_FIELD_VALUE not in detail
    assert len(await _open_entries(clean_jobs_app.backend)) == 1
    assert await _audit_rows(module_pg_pool, schema, action) == []


@pytest.mark.parametrize(
    ("url", "action", "data"),
    _BULK_REQUESTS,
    ids=("redrive", "discard"),
)
async def test_a_declared_host_form_field_is_accepted_and_never_reaches_the_audit_trail(
    url: str,
    action: str,
    data: dict[str, str],
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A declared name the operation does not read is tolerated and nothing
    more: the run writes, and the field's value appears in no response and no
    audit row. An overlapping declared name keeps its normal audit semantics."""
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    await _seed_failed_episode(clean_jobs_app.backend)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(
        module_pg_pool,
        schema,
        backend=clean_jobs_app.backend,
        extra_form_fields=(_HOST_FORM_FIELD, "reason"),
    )

    with structlog.testing.capture_logs() as logs:
        resp = await _post(
            app, url, {**data, _HOST_FORM_FIELD: _HOST_FORM_FIELD_VALUE}, token=token
        )

    assert resp.status_code == 200, resp.text[:400]
    assert _HOST_FORM_FIELD_VALUE not in resp.text
    assert all(_HOST_FORM_FIELD_VALUE not in value for value in resp.headers.values())
    assert _HOST_FORM_FIELD_VALUE not in repr(logs)
    assert await _open_entries(clean_jobs_app.backend) == []
    [row] = await _audit_rows(module_pg_pool, schema, action)
    assert _HOST_FORM_FIELD_VALUE not in row["detail"]
    assert row["reason"] == data.get("reason")


@pytest.mark.parametrize(
    ("url", "action", "data"),
    _BULK_REQUESTS,
    ids=("redrive", "discard"),
)
async def test_a_declared_host_form_field_leaves_the_operation_gates_live(
    url: str,
    action: str,
    data: dict[str, str],
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Tolerating a host field changes nothing else: a submission carrying it
    still needs TaskQ's own CSRF token and the operation's confirmation."""
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    await _seed_failed_episode(clean_jobs_app.backend)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(
        module_pg_pool,
        schema,
        backend=clean_jobs_app.backend,
        extra_form_fields=(_HOST_FORM_FIELD, "csrf_token", "confirm_all_open"),
    )
    host_field = {_HOST_FORM_FIELD: _HOST_FORM_FIELD_VALUE}

    async with admin_client(app) as client:
        no_taskq_token = await client.post(url, data={**data, **host_field})
        client.cookies.set("taskq_csrf_token", token)
        declined = await client.post(
            url,
            data={
                **data,
                "csrf_token": token,
                "confirm_all_open": "false",
                **host_field,
            },
        )

    assert no_taskq_token.status_code == 403
    assert declined.status_code == 400, "a non-'on' confirmation is not consent to sweep"
    assert len(await _open_entries(clean_jobs_app.backend)) == 1
    assert await _audit_rows(module_pg_pool, schema, action) == []


@pytest.mark.parametrize(
    ("url", "action", "data"),
    _BULK_REQUESTS,
    ids=("redrive", "discard"),
)
async def test_an_undeclared_field_is_refused_and_the_accepted_list_names_the_configured_field(
    url: str,
    action: str,
    data: dict[str, str],
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A typo is still refused, and the refusal names what the route now
    accepts: the configured host field is part of that answer."""
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    await _seed_failed_episode(clean_jobs_app.backend)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(
        module_pg_pool,
        schema,
        backend=clean_jobs_app.backend,
        extra_form_fields=(_HOST_FORM_FIELD,),
    )

    resp = await _post(
        app,
        url,
        {**data, _HOST_FORM_FIELD: _HOST_FORM_FIELD_VALUE, "quuee": "x"},
        token=token,
    )

    assert resp.status_code == 400
    detail = resp.json()["detail"]
    assert "quuee" in detail
    assert _HOST_FORM_FIELD in detail
    assert _HOST_FORM_FIELD_VALUE not in detail
    assert len(await _open_entries(clean_jobs_app.backend)) == 1
    assert await _audit_rows(module_pg_pool, schema, action) == []


async def test_bulk_all_open_confirmation_reaches_the_backend(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    token = await admin_csrf_token(module_pg_pool, schema)
    backend = StubBackend(redrive_batch_result=RedriveBatchResult(outcomes=()))
    app = admin_app(module_pg_pool, schema, backend=backend)

    resp = await _post(
        app,
        "/dead-letters/redrive",
        {"confirm_all_open": "on", "limit": "5", "actor": "ignored-by-all-open"},
        token=token,
    )

    assert resp.status_code == 200
    assert "Redrive finished: 0 redriven" in resp.text
    assert len(backend.redrive_dead_letters_calls) == 1
    filters, kwargs = backend.redrive_dead_letters_calls[0]
    # The confirmation names every open entry and says it ignores the page's
    # filters, so the submitted filter must not narrow the sweep.
    assert filters.has_predicates() is False
    assert kwargs["limit"] == 5


@pytest.mark.parametrize(
    ("url", "data"),
    [
        ("/dead-letters/redrive", {}),
        ("/dead-letters/discard", {"reason": "obsolete"}),
    ],
    ids=("redrive", "discard"),
)
async def test_bulk_false_all_open_value_never_confirms_an_unfiltered_sweep(
    url: str,
    data: dict[str, str],
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A serialized false checkbox is not consent to target every open entry."""
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    token = await admin_csrf_token(module_pg_pool, schema)
    backend = StubBackend(
        redrive_batch_result=RedriveBatchResult(outcomes=()),
        discard_result=DiscardBatchResult(dead_letter_ids=()),
    )
    app = admin_app(module_pg_pool, schema, backend=backend)

    resp = await _post(app, url, {**data, "confirm_all_open": "false"}, token=token)

    assert resp.status_code == 400
    assert backend.redrive_dead_letters_calls == []
    assert backend.discard_dead_letters_calls == []


async def test_bulk_discard_rejects_a_blank_reason_before_the_backend(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    token = await admin_csrf_token(module_pg_pool, schema)
    backend = StubBackend()
    app = admin_app(module_pg_pool, schema, backend=backend)

    resp = await _post(
        app, "/dead-letters/discard", {"confirm_all_open": "on", "reason": "   "}, token=token
    )

    assert resp.status_code == 422
    assert backend.discard_dead_letters_calls == []


# ── single redrive: outcome mapping (the Backend contract boundary) ─────


class _ScriptedRedriveBackend:
    """The Backend boundary for one documented redrive outcome."""

    def __init__(self, outcome: RedriveOutcome) -> None:
        self._outcome = outcome
        self.calls: list[tuple[UUID, dict[str, Any]]] = []

    async def redrive_dead_letter(self, dead_letter_id: UUID, **kwargs: Any) -> RedriveOutcome:
        self.calls.append((dead_letter_id, kwargs))
        return self._outcome


@pytest.mark.parametrize(
    ("status", "expected_phrase"),
    [
        ("not_open", "already closed"),
        ("source_unavailable", "jobs_archive"),
        ("skipped_batch_member", "batch"),
        ("skipped_deadline_required", "--time-budget"),
        ("skipped_singleton_active", "singleton"),
    ],
)
async def test_single_redrive_hard_refusals_are_truthful_conflicts(
    status: str,
    expected_phrase: str,
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    token = await admin_csrf_token(module_pg_pool, schema)
    entry_id = new_uuid()
    backend = _ScriptedRedriveBackend(
        RedriveOutcome(dead_letter_id=entry_id, status=cast("RedriveStatus", status))
    )
    app = admin_app(module_pg_pool, schema, backend=backend)

    resp = await _post(app, f"/dead-letters/{entry_id}/redrive", {}, token=token)

    assert resp.status_code == 409
    assert expected_phrase in resp.json()["detail"]
    assert await _audit_rows(module_pg_pool, schema, "dlq.redrive") == []


async def test_single_redrive_not_found_is_404_without_audit(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    token = await admin_csrf_token(module_pg_pool, schema)
    entry_id = new_uuid()
    backend = _ScriptedRedriveBackend(RedriveOutcome(dead_letter_id=entry_id, status="not_found"))
    app = admin_app(module_pg_pool, schema, backend=backend)

    resp = await _post(app, f"/dead-letters/{entry_id}/redrive", {}, token=token)

    assert resp.status_code == 404
    assert await _audit_rows(module_pg_pool, schema, "dlq.redrive") == []


async def test_single_redrive_workflow_owned_names_the_run_and_its_verb(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    token = await admin_csrf_token(module_pg_pool, schema)
    entry_id = new_uuid()
    backend = _ScriptedRedriveBackend(
        RedriveOutcome(
            dead_letter_id=entry_id,
            status="skipped_workflow_owned",
            flow_id="flow-1",
            step_key="charge",
        )
    )
    app = admin_app(module_pg_pool, schema, backend=backend, base_path="/taskq")

    resp = await _post(app, f"/taskq/dead-letters/{entry_id}/redrive", {}, token=token)

    assert resp.status_code == 409
    detail = resp.json()["detail"]
    assert "/taskq/workflows/flow-1" in detail
    assert "taskq flows retry flow-1 charge" in detail
    assert await _audit_rows(module_pg_pool, schema, "dlq.redrive") == []


async def test_single_redrive_workflow_owned_omits_the_run_link_when_the_surface_is_disabled(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The workflow-owned refusal keeps its safety guard and its CLI remedy
    when the workflow UI is off; only the dead /workflows path goes, and the
    run id is still named so the operator can act."""
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    token = await admin_csrf_token(module_pg_pool, schema)
    entry_id = new_uuid()
    backend = _ScriptedRedriveBackend(
        RedriveOutcome(
            dead_letter_id=entry_id,
            status="skipped_workflow_owned",
            flow_id="flow-1",
            step_key="charge",
        )
    )
    app = admin_app(
        module_pg_pool, schema, backend=backend, base_path="/taskq", enable_workflows=False
    )

    resp = await _post(app, f"/taskq/dead-letters/{entry_id}/redrive", {}, token=token)

    assert resp.status_code == 409
    detail = resp.json()["detail"]
    assert "flow-1" in detail
    assert "/workflows/" not in detail
    assert "taskq flows retry flow-1 charge" in detail
    assert await _audit_rows(module_pg_pool, schema, "dlq.redrive") == []


async def test_single_redrive_workflow_guidance_shell_quotes_a_spaced_step_key(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The HTML-visible remedy preserves a spaced node key as one shell argument."""
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    token = await admin_csrf_token(module_pg_pool, schema)
    entry_id = new_uuid()
    step_key = "charge card"
    backend = _ScriptedRedriveBackend(
        RedriveOutcome(
            dead_letter_id=entry_id,
            status="skipped_workflow_owned",
            flow_id="flow-1",
            step_key=step_key,
        )
    )
    app = admin_app(module_pg_pool, schema, backend=backend)

    resp = await _post(app, f"/dead-letters/{entry_id}/redrive", {}, token=token)

    assert resp.status_code == 409
    detail = resp.json()["detail"]
    command = next(line for line in detail.splitlines() if "taskq flows retry" in line)
    assert shlex.split(command[command.index("taskq flows retry") :].rstrip(".")) == [
        "taskq",
        "flows",
        "retry",
        "flow-1",
        step_key,
    ]


# ── single mutations over real PostgreSQL ───────────────────────────────


async def test_single_redrive_lands_audits_and_redirects_to_the_episode(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    backend = clean_jobs_app.backend
    entry = await _seed_failed_episode(backend)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)

    resp = await _post(app, f"/dead-letters/{entry.dead_letter_id}/redrive", {}, token=token)

    assert resp.status_code == 303
    assert resp.headers["location"] == f"/dead-letters/{entry.dead_letter_id}"
    closed = await backend.get_dead_letter(entry.dead_letter_id)
    assert closed is not None and closed.state == "redriven"
    rows = await _audit_rows(module_pg_pool, schema, "dlq.redrive")
    assert len(rows) == 1
    assert rows[0]["target_type"] == "dead_letter"
    assert rows[0]["target_id"] == str(entry.dead_letter_id)
    detail = _audit_detail(rows[0])
    assert detail["status"] == "redriven"
    assert detail["redriven_job_id"] == str(closed.redriven_job_id)


async def test_single_redrive_replay_with_form_request_id_is_idempotent(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Row and detail redrive forms mint a UUID request_id; replaying the
    submitted form answers 303 without cloning a second job or writing a
    second audit row."""
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    backend = clean_jobs_app.backend
    entry = await _seed_failed_episode(backend)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)
    action = f"/dead-letters/{entry.dead_letter_id}/redrive"

    listing = await _get(app, "/dead-letters")
    detail_page = await _get(app, f"/dead-letters/{entry.dead_letter_id}")
    assert listing.status_code == 200
    assert detail_page.status_code == 200

    row_inputs = _form_hidden_inputs(listing.text, action)
    detail_inputs = _form_hidden_inputs(detail_page.text, action)
    assert "request_id" in row_inputs, "row redrive form must submit a hidden request_id"
    assert "request_id" in detail_inputs, "detail redrive form must submit a hidden request_id"
    row_request_id = UUID(row_inputs["request_id"])
    detail_request_id = UUID(detail_inputs["request_id"])
    assert row_request_id != detail_request_id

    first = await _post(app, action, {"request_id": str(detail_request_id)}, token=token)
    assert first.status_code == 303
    assert first.headers["location"] == f"/dead-letters/{entry.dead_letter_id}"
    closed = await backend.get_dead_letter(entry.dead_letter_id)
    assert closed is not None and closed.state == "redriven"
    assert closed.request_id == detail_request_id
    assert closed.redriven_job_id is not None
    assert len(await _audit_rows(module_pg_pool, schema, "dlq.redrive")) == 1

    replay = await _post(app, action, {"request_id": str(detail_request_id)}, token=token)
    assert replay.status_code == 303
    assert replay.headers["location"] == f"/dead-letters/{entry.dead_letter_id}"
    after_replay = await backend.get_dead_letter(entry.dead_letter_id)
    assert after_replay is not None and after_replay.redriven_job_id == closed.redriven_job_id
    assert len(await _audit_rows(module_pg_pool, schema, "dlq.redrive")) == 1


async def test_single_redrive_concurrent_replay_is_idempotent(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two submissions of one rendered form racing each other still create
    one redrive and one audit row, rather than relying on the operator to
    serialize a double-click."""
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    backend = clean_jobs_app.backend
    entry = await _seed_failed_episode(backend)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)
    action = f"/dead-letters/{entry.dead_letter_id}/redrive"
    request_id = new_uuid()

    async with admin_client(app) as client:
        client.cookies.set("taskq_csrf_token", token)
        responses = await asyncio.gather(
            client.post(
                action,
                data={"csrf_token": token, "request_id": str(request_id)},
            ),
            client.post(
                action,
                data={"csrf_token": token, "request_id": str(request_id)},
            ),
        )

    assert [response.status_code for response in responses] == [303, 303]
    closed = await backend.get_dead_letter(entry.dead_letter_id)
    assert closed is not None and closed.state == "redriven"
    assert closed.request_id == request_id
    assert closed.redriven_job_id is not None
    async with module_pg_pool.acquire() as conn:
        clone_count = await conn.fetchval(
            f"SELECT count(*) FROM \"{schema}\".jobs WHERE metadata->>'dead_letter_id' = $1",  # noqa: S608  # Why: fixture-owned schema identifier; the id is a $1 bind.
            str(entry.dead_letter_id),
        )
    assert clone_count == 1
    assert len(await _audit_rows(module_pg_pool, schema, "dlq.redrive")) == 1


async def test_single_redrive_rejects_malformed_request_id(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-UUID request_id is refused at the route boundary before the backend runs."""
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    token = await admin_csrf_token(module_pg_pool, schema)
    entry_id = new_uuid()
    backend = _ScriptedRedriveBackend(RedriveOutcome(dead_letter_id=entry_id, status="redriven"))
    app = admin_app(module_pg_pool, schema, backend=backend)

    resp = await _post(
        app,
        f"/dead-letters/{entry_id}/redrive",
        {"request_id": "not-a-uuid"},
        token=token,
    )

    assert resp.status_code == 400
    assert "request_id" in resp.json()["detail"]
    assert backend.calls == []


async def test_single_discard_closes_the_episode_and_audits_the_reason(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    backend = clean_jobs_app.backend
    entry = await _seed_failed_episode(backend)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)

    resp = await _post(
        app,
        f"/dead-letters/{entry.dead_letter_id}/discard",
        {"reason": "  obsolete work  "},
        token=token,
    )

    assert resp.status_code == 303
    closed = await backend.get_dead_letter(entry.dead_letter_id)
    assert closed is not None and closed.state == "discarded"
    rows = await _audit_rows(module_pg_pool, schema, "dlq.discard")
    assert len(rows) == 1
    assert rows[0]["reason"] == "obsolete work"
    assert rows[0]["target_id"] == str(entry.dead_letter_id)


async def test_single_discard_blank_reason_is_422_and_changes_nothing(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    backend = clean_jobs_app.backend
    entry = await _seed_failed_episode(backend)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)

    resp = await _post(
        app, f"/dead-letters/{entry.dead_letter_id}/discard", {"reason": "  "}, token=token
    )

    assert resp.status_code == 422
    open_entry = await backend.get_dead_letter(entry.dead_letter_id)
    assert open_entry is not None and open_entry.state == "open"
    assert await _audit_rows(module_pg_pool, schema, "dlq.discard") == []


async def test_single_discard_on_a_closed_episode_is_a_conflict(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    backend = clean_jobs_app.backend
    entry = await _seed_failed_episode(backend)
    assert (await backend.redrive_dead_letter(entry.dead_letter_id)).status == "redriven"
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)

    resp = await _post(
        app,
        f"/dead-letters/{entry.dead_letter_id}/discard",
        {"reason": "obsolete"},
        token=token,
    )

    assert resp.status_code == 409
    assert await _audit_rows(module_pg_pool, schema, "dlq.discard") == []


# ── bulk mutations over real PostgreSQL ─────────────────────────────────


@pytest.mark.parametrize(
    ("url", "extra_data", "entry_count", "expected_outcome"),
    [
        (
            "/dead-letters/redrive",
            {},
            202,
            "Redrive finished: 0 redriven, 201 refused (201 examined).",
        ),
        (
            "/dead-letters/discard",
            {"reason": "obsolete"},
            402,
            "Discard finished: 201 discarded.",
        ),
    ],
    ids=("redrive", "discard"),
)
async def test_bulk_response_paginates_with_the_list_page_cap(
    url: str,
    extra_data: dict[str, str],
    entry_count: int,
    expected_outcome: str,
    clean_jobs_app: JobsApp,
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A valid bulk bound above 200 must not produce an invalid next-page URL."""
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; no other input is interpolated.
        "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, entered_at) "
        "SELECT pg_catalog.uuidv7(), 1, 'bulk-page-boundary', 'default', 'failed', 'failed', "
        "clock_timestamp() + n * interval '1 microsecond' FROM generate_series(1, $1::int) AS n",
        entry_count,
    )
    app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)
    token = await admin_csrf_token(module_pg_pool, schema)

    resp = await _post(
        app,
        url,
        {"actor": "bulk-page-boundary", "limit": "201", **extra_data},
        token=token,
    )

    assert resp.status_code == 200
    assert expected_outcome in resp.text
    # Capping the GET page must not rewrite the bulk run's own bound or make
    # a re-run from this response silently narrower than the run just shown.
    assert "Each run examines up to 201 newest matching open entries." in resp.text
    assert _form_hidden_inputs(resp.text, url)["limit"] == "201"
    match = re.search(r'href="([^"]*cursor=[^"]*)"', resp.text)
    assert match is not None, resp.text
    next_url = html_module.unescape(match.group(1))
    next_page = await _get(app, next_url)
    assert next_page.status_code == 200
    assert "Next page" not in next_page.text


async def test_bulk_redrive_surfaces_counts_and_writes_one_summary_row(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await failed_job(backend, worker_id)
    await failed_job(backend, worker_id)
    flow_id = str(new_uuid())
    workflow_job = await enqueue_and_claim(
        backend, worker_id, metadata={"flow_id": flow_id}, fairness_key=flow_id
    )
    async with module_pg_pool.acquire() as conn:
        await stamp_terminal_status(conn, schema, workflow_job, step_key="charge")
    assert len(await _open_entries(backend)) == 3

    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)
    resp = await _post(app, "/dead-letters/redrive", {"confirm_all_open": "on"}, token=token)

    assert resp.status_code == 200
    body = resp.text
    assert "Redrive finished: 2 redriven, 1 refused" in body
    assert "skipped_workflow_owned: 1" in body
    assert f"taskq flows retry {flow_id} charge" in body

    rows = await _audit_rows(module_pg_pool, schema, "dlq.redrive")
    assert len(rows) == 1
    detail = _audit_detail(rows[0])
    assert rows[0]["target_id"] == "all-open"
    assert detail["all_open"] is True
    assert detail["examined"] == 3
    assert detail["redriven"] == 2
    assert detail["refused"] == {"skipped_workflow_owned": 1}
    assert "already_redriven" not in detail


async def test_bulk_discard_reports_an_empty_match_without_auditing(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    entry_id = await _insert_entry(clean_pg_conn, schema, actor="someone_else")
    token = await admin_csrf_token(module_pg_pool, schema)
    backend = StubBackend(
        discard_result=DiscardBatchResult(dead_letter_ids=()),
    )
    app = admin_app(module_pg_pool, schema, backend=backend)

    resp = await _post(
        app,
        "/dead-letters/discard",
        {"actor": "nobody", "reason": "obsolete"},
        token=token,
    )

    assert resp.status_code == 200
    assert "Discard finished: 0 discarded" in resp.text
    assert "No open dead letters matched" in resp.text
    assert backend.discard_dead_letters_calls[0][1]["reason"] == "obsolete"
    assert await _audit_rows(module_pg_pool, schema, "dlq.discard") == []
    async with module_pg_pool.acquire() as conn:
        state = await conn.fetchval(
            f'SELECT state FROM "{schema}".dead_letter_entries WHERE dead_letter_id = $1',  # noqa: S608  # Why: fixture-owned schema identifier; the id is a $1 bind.
            entry_id,
        )
    assert state == "open"


async def test_bulk_discard_writes_one_summary_row_with_its_reason(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    token = await admin_csrf_token(module_pg_pool, schema)
    backend = StubBackend(discard_result=DiscardBatchResult(dead_letter_ids=(new_uuid(),)))
    app = admin_app(module_pg_pool, schema, backend=backend)

    resp = await _post(
        app,
        "/dead-letters/discard",
        {"actor": "doomed", "reason": "obsolete work"},
        token=token,
    )

    assert resp.status_code == 200
    assert "Discard finished: 1 discarded" in resp.text
    rows = await _audit_rows(module_pg_pool, schema, "dlq.discard")
    assert len(rows) == 1
    assert rows[0]["reason"] == "obsolete work"
    assert rows[0]["target_id"] == "actor=doomed"
    detail = _audit_detail(rows[0])
    assert detail["filters"] == {"actor": "doomed"}
    assert detail["discarded"] == 1


# ── post-commit degradation and partial failure ─────────────────────────


async def test_redrive_lands_and_counts_when_the_audit_checkout_fails(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader

    import taskq.web.admin._audit as audit_mod
    from taskq.testing.otel import counter_value

    _enable_redrive(monkeypatch)
    reader = InMemoryMetricReader()
    meter = MeterProvider(metric_readers=[reader]).get_meter("taskq-dlq-admin")
    monkeypatch.setattr(
        audit_mod,
        "_record_failed_counter",
        meter.create_counter("taskq.admin.audit.record_failed"),
    )

    schema = module_pg_schema.schema_name
    backend = clean_jobs_app.backend
    entry = await _seed_failed_episode(backend)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)
    app.dependency_overrides[get_admin_pool] = lambda: AlwaysExhaustedPool()

    resp = await _post(app, f"/dead-letters/{entry.dead_letter_id}/redrive", {}, token=token)

    # The mutation landed; the response must not call it a failure, and the
    # lost attribution is counted so an operator can alert on it.
    assert resp.status_code == 303
    closed = await backend.get_dead_letter(entry.dead_letter_id)
    assert closed is not None and closed.state == "redriven"
    assert await _audit_rows(module_pg_pool, schema, "dlq.redrive") == []
    assert counter_value(reader, "taskq.admin.audit.record_failed") == 1


class _FailsAfterTheFirstBatch:
    """A Backend whose bulk redrive commits one batch, then loses the database."""

    def __init__(self, backend: Any) -> None:
        self._backend = backend

    async def redrive_dead_letters(self, filters: DeadLetterFilter, **kwargs: Any) -> NoReturn:
        # Commit exactly one bounded batch -- the layer a real mid-run loss
        # would strand -- and then lose the database.
        kwargs.pop("limit", None)
        kwargs.pop("batch_size", None)
        await self._backend.redrive_dead_letters(filters, limit=1, batch_size=1, **kwargs)
        raise ConnectionError("simulated mid-run connection loss")


async def test_bulk_redrive_mid_stream_failure_is_reported_unknown(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    real_backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(real_backend, worker_id)
    await failed_job(real_backend, worker_id)
    await failed_job(real_backend, worker_id)
    assert len(await _open_entries(real_backend)) == 2

    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=_FailsAfterTheFirstBatch(real_backend))
    resp = await _post(app, "/dead-letters/redrive", {"confirm_all_open": "on"}, token=token)

    assert resp.status_code == 503
    detail = resp.json()["detail"]
    assert "The bulk redrive failed." in detail
    assert "may already have been" in detail
    assert "re-check the list" in detail
    # Exactly the first batch landed; the response never claims a total.
    assert len(await _open_entries(real_backend)) == 1

    rows = await _audit_rows(module_pg_pool, schema, "dlq.redrive")
    assert len(rows) == 1
    audited = _audit_detail(rows[0])
    assert audited["status"] == "failed_unknown"
    assert audited["error_type"] == "ConnectionError"
    assert "redriven" not in audited


class _FailsDiscardAfterTheFirstBatch:
    """A Backend whose bulk discard commits one batch, then loses the database."""

    def __init__(self, backend: Any) -> None:
        self._backend = backend

    async def discard_dead_letters(self, filters: DeadLetterFilter, **kwargs: Any) -> NoReturn:
        kwargs.pop("limit", None)
        kwargs.pop("batch_size", None)
        await self._backend.discard_dead_letters(filters, limit=1, batch_size=1, **kwargs)
        raise ConnectionError("simulated mid-run connection loss")


async def test_bulk_discard_mid_stream_failure_is_reported_unknown(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Discard names possible committed progress and audits no invented count."""
    schema = module_pg_schema.schema_name
    real_backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(real_backend, worker_id)
    await failed_job(real_backend, worker_id)
    await failed_job(real_backend, worker_id)
    assert len(await _open_entries(real_backend)) == 2

    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=_FailsDiscardAfterTheFirstBatch(real_backend))
    resp = await _post(
        app,
        "/dead-letters/discard",
        {"confirm_all_open": "on", "reason": "obsolete work"},
        token=token,
    )

    assert resp.status_code == 503
    detail = resp.json()["detail"]
    assert "The bulk discard failed." in detail
    assert "may already have been" in detail
    assert "re-check the list" in detail
    assert len(await _open_entries(real_backend)) == 1

    rows = await _audit_rows(module_pg_pool, schema, "dlq.discard")
    assert len(rows) == 1
    assert rows[0]["reason"] == "obsolete work"
    audited = _audit_detail(rows[0])
    assert audited["status"] == "failed_unknown"
    assert audited["error_type"] == "ConnectionError"
    assert "discarded" not in audited


class _FailsBeforeFirstWrite:
    """A Backend whose bulk operations fail before any batch writes."""

    async def redrive_dead_letters(self, filters: DeadLetterFilter, **kwargs: Any) -> NoReturn:
        raise ConnectionError("simulated initial checkout failure")

    async def discard_dead_letters(self, filters: DeadLetterFilter, **kwargs: Any) -> NoReturn:
        raise ConnectionError("simulated initial checkout failure")


@pytest.mark.parametrize(
    ("url", "extra_data", "audit_action"),
    [
        ("/dead-letters/redrive", {}, "dlq.redrive"),
        ("/dead-letters/discard", {"reason": "obsolete work"}, "dlq.discard"),
    ],
    ids=("redrive", "discard"),
)
async def test_bulk_failure_before_first_write_audits_failed_unknown(
    url: str,
    extra_data: dict[str, str],
    audit_action: str,
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When a bulk call fails before committing anything, the audit trail must
    record unknown progress rather than asserting partial application."""
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    real_backend = clean_jobs_app.backend
    await _seed_failed_episode(real_backend)
    assert len(await _open_entries(real_backend)) == 1

    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=_FailsBeforeFirstWrite())
    resp = await _post(app, url, {"confirm_all_open": "on", **extra_data}, token=token)

    assert resp.status_code == 503
    detail = resp.json()["detail"]
    assert "part-way" not in detail
    assert "may already have been" in detail
    assert len(await _open_entries(real_backend)) == 1

    rows = await _audit_rows(module_pg_pool, schema, audit_action)
    assert len(rows) == 1
    audited = _audit_detail(rows[0])
    assert audited["status"] == "failed_unknown"
    assert audited["error_type"] == "ConnectionError"
    assert "redriven" not in audited
    assert "discarded" not in audited


# ── accessibility ───────────────────────────────────────────────────────


async def test_dead_letter_pages_suppress_meta_refresh(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """List, detail, and bulk POST responses omit meta refresh so typed
    filters, discard reasons, focus, and one-shot bulk summaries are not
    destroyed every polling interval."""
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    backend = clean_jobs_app.backend
    entry = await _seed_failed_episode(backend)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)

    listing = await _get(app, "/dead-letters")
    detail = await _get(app, f"/dead-letters/{entry.dead_letter_id}")
    bulk_redrive = await _post(
        app, "/dead-letters/redrive", {"actor": "no-such-actor"}, token=token
    )
    bulk_discard = await _post(
        app,
        "/dead-letters/discard",
        {"actor": "no-such-actor", "reason": "obsolete"},
        token=token,
    )

    for label, resp in (
        ("list", listing),
        ("detail", detail),
        ("bulk redrive", bulk_redrive),
        ("bulk discard", bulk_discard),
    ):
        assert resp.status_code == 200, label
        assert 'http-equiv="refresh"' not in resp.text, f"{label} emitted meta refresh"


async def test_row_action_buttons_have_unique_action_plus_entry_names(
    clean_jobs_app: JobsApp,
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    first = await _insert_entry(clean_pg_conn, schema, dlq_reason="poison")
    second = await _insert_entry(clean_pg_conn, schema, dlq_reason="deadline_exceeded")

    resp = await _get(
        admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend), "/dead-letters"
    )

    assert resp.status_code == 200
    labels = re.findall(r'aria-label="((?:Redrive|Discard) dead letter [0-9a-f-]+)"', resp.text)
    assert len(labels) == 4, labels
    assert len(set(labels)) == 4
    for entry_id in (first, second):
        assert f"Redrive dead letter {entry_id}" in labels
        assert f"Discard dead letter {entry_id}" in labels
    # Every filter control has a visible label bound by id, and each row's
    # reason is rendered as text, never conveyed by color alone.
    for control in (
        "dead-letter-actor",
        "dead-letter-queue",
        "dead-letter-error-class",
        "dead-letter-reason",
        "dead-letter-owner-kind",
    ):
        assert f'for="{control}"' in resp.text
    assert "poison" in resp.text
    assert "deadline_exceeded" in resp.text


@pytest.mark.parametrize(
    ("path", "form"),
    [
        pytest.param(
            "/dead-letters/redrive",
            {"confirm_all_open": "on", "limit": "1"},
            id="bulk-redrive",
        ),
        pytest.param(
            "/dead-letters/discard",
            {"confirm_all_open": "on", "limit": "1", "reason": "obsolete"},
            id="bulk-discard",
        ),
    ],
)
async def test_bulk_post_refreshes_db_clock_offset_before_rendering_ages(
    path: str,
    form: dict[str, str],
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """HTML-returning bulk DLQ POST routes must refresh an expired DB clock
    offset before rendering ``time_ago`` ages so stale drift is not displayed."""
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await failed_job(backend, worker_id)
    await failed_job(backend, worker_id)

    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)

    # Seed this app's offset expired and stale (+5 min), simulating a tab left
    # open past the 30 s offset TTL after clock drift. A fresh probe
    # re-measures ~0 s.
    offset = app.state.taskq_db_clock_offset
    offset.seconds = 300.0
    offset.expires_at = 0.0

    resp = await _post(app, path, form, token=token)

    assert resp.status_code == 200
    remaining = await _open_entries(backend)
    assert len(remaining) == 1
    assert str(remaining[0].dead_letter_id) in resp.text, (
        "the remaining open dead letter must render in the returned HTML list"
    )
    assert offset.expires_at > 0.0, (
        "HTML-returning DLQ bulk POST must refresh an expired DB clock offset"
    )
    assert abs(offset.seconds) < 10.0, (
        f"expected refreshed DB clock offset near 0 s, got {offset.seconds!r}"
    )
    assert ">5 minutes ago</td>" not in resp.text, (
        "HTML-returning DLQ bulk POST rendered a just-created row using an "
        "expired, stale clock offset instead of refreshing it"
    )
    assert re.search(r">(?:now|a second ago|\d+ seconds ago)</td>", resp.text) is not None, (
        "expected a just-created dead letter age (<1 min) after refreshing the DB clock offset"
    )


async def test_bulk_post_refreshes_the_offset_under_legacy_app_state_wiring(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A host that wires ``app.state`` by hand - no ``setup_admin_state`` -
    still re-measures the offset its own filter renders with before the bulk
    response, so the re-rendered ages are not stale."""
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await failed_job(backend, worker_id)
    await failed_job(backend, worker_id)

    token = await admin_csrf_token(module_pg_pool, schema)
    app, bundle = legacy_wired_admin_app(module_pg_pool, schema=schema, backend=backend)
    bundle.db_clock_offset.seconds = 300.0
    bundle.db_clock_offset.expires_at = 0.0

    resp = await _post(
        app, "/dead-letters/redrive", {"confirm_all_open": "on", "limit": "1"}, token=token
    )

    assert resp.status_code == 200, resp.text[:200]
    assert abs(bundle.db_clock_offset.seconds) < 10.0, (
        "the bulk response must refresh the same offset its filter renders with"
    )
    assert not hasattr(app.state, "taskq_db_clock_offset"), (
        "the manual wiring never writes the TaskQ-namespaced keys"
    )
    assert ">5 minutes ago</td>" not in resp.text, (
        "the re-rendered list aged the remaining row from the stale offset"
    )


# ── bounded pool checkouts across DLQ reads, mutations, and lifecycle ───


def _fresh_clock_offset(app: FastAPI) -> None:
    """Keep the app's clock-offset cache fresh so the offset refresh cannot mask a route checkout."""
    app.state.taskq_db_clock_offset.expires_at = time.monotonic() + 300.0


@pytest.mark.parametrize(
    "path_kind",
    ["list", "detail"],
)
@pytest.mark.parametrize(
    "wiring",
    ["postgres_backend", "client"],
)
async def test_read_pages_with_postgres_backend_or_client_bound_checkouts_on_saturated_pool(
    path_kind: str,
    wiring: str,
    clean_jobs_app: JobsApp,
    pg_dsn: str,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Concrete ``PostgresBackend`` and ``client=TaskQ`` mounts route DLQ reads
    through the bounded admin read adapter so a saturated pool answers 503 with
    ``Retry-After: 2`` and logs ``pool-acquire-timeout`` with ``role="admin-read"``."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.25")
    schema = module_pg_schema.schema_name
    entry = await _seed_failed_episode(clean_jobs_app.backend)
    url = "/dead-letters" if path_kind == "list" else f"/dead-letters/{entry.dead_letter_id}"

    if wiring == "postgres_backend":
        exhausted = AlwaysExhaustedPool()
        app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)
        _fresh_clock_offset(app)
        app.state.taskq_pg_pool = exhausted

        with structlog.testing.capture_logs() as logs:
            resp = await _get(app, url)

        assert exhausted.timeouts == [0.25]
    else:

        async def _single_conn_pool() -> asyncpg.Pool:
            return await asyncpg.create_pool(pg_dsn, min_size=1, max_size=1)

        tq = TaskQ(pool_factory=_single_conn_pool, schema=schema)
        await tq.open()
        try:
            app = FastAPI()
            bundle = create_router(client=tq)
            setup_admin_state(app, bundle)
            app.include_router(bundle.router)
            _fresh_clock_offset(app)

            # Hold the sole connection via the public pg_pool accessor to trigger
            # real asyncpg saturation timeout on the bounded read checkout.
            async with tq.pg_pool.acquire():
                with structlog.testing.capture_logs() as logs:
                    resp = await _get(app, url)
        finally:
            await tq.close()

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "2"
    assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in resp.json()["detail"]
    timeout_logs = [entry for entry in logs if entry.get("event") == "pool-acquire-timeout"]
    assert len(timeout_logs) == 1
    assert timeout_logs[0]["role"] == "admin-read"
    assert timeout_logs[0]["acquire_timeout"] == 0.25


async def test_non_postgres_backends_pass_through_read_and_mutation_dependencies(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``StubBackend`` and ``InMemoryBackend`` pass straight through
    ``get_read_backend`` and ``get_backend`` without touching the admin pool."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    for backend in (StubBackend(), InMemoryBackend(clock=SystemClock())):
        exhausted = AlwaysExhaustedPool()
        app = admin_app(cast("Any", exhausted), "taskq", backend=backend)
        _fresh_clock_offset(app)

        request = SimpleNamespace(app=app)
        assert get_backend(cast("Any", request)) is backend
        assert (
            get_read_backend(
                cast("Any", request),
                schema="taskq",
            )
            is backend
        )

        resp = await _get(app, "/dead-letters")
        assert resp.status_code == 200
        assert exhausted.timeouts == []


def test_mismatched_postgres_backend_schema_rejected_at_construction_and_setup(
    module_pg_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A concrete ``PostgresBackend`` whose schema disagrees with the admin
    schema is rejected immediately in both ``create_router`` and
    ``setup_admin_state``."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    backend = postgres_backend_for_pool(module_pg_pool, "schema_alpha")

    with pytest.raises(ValueError, match="schema"):
        create_router(module_pg_pool, schema="schema_beta", backend=backend)

    app = FastAPI()
    deferred = create_router(schema="schema_beta")
    with pytest.raises(ValueError, match="schema"):
        setup_admin_state(app, deferred, pg_pool=module_pg_pool, backend=backend)
    assert not hasattr(app.state, "taskq_pg_pool")


async def test_rebuilt_bundle_invalidates_cached_read_adapter_for_schema_and_timeout(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Installing a rebuilt bundle via ``setup_admin_state`` clears
    ``taskq_pool_backend`` so subsequent reads adopt the new schema and
    ``TASKQ_ADMIN_ACQUIRE_TIMEOUT``."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    schema = module_pg_schema.schema_name
    entry_id = await _insert_entry(clean_pg_conn, schema, actor="rebuilt-bundle-actor")

    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "1.5")
    app = FastAPI()
    first = create_router(module_pg_pool, schema="absent_schema_first")
    setup_admin_state(app, first)
    app.include_router(first.router)

    # Populate taskq_pool_backend under the first bundle (absent schema degrades to notice).
    first_resp = await _get(app, "/dead-letters")
    assert first_resp.status_code == 200
    assert "taskq migrate up" in first_resp.text
    assert app.state.taskq_pool_backend is not None

    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.2")
    second = create_router(module_pg_pool, schema=schema)
    setup_admin_state(app, second)
    assert app.state.taskq_pool_backend is None

    # Reads now target the replacement bundle's schema.
    second_resp = await _get(app, "/dead-letters")
    assert second_resp.status_code == 200
    assert str(entry_id) in second_resp.text

    # And saturation uses the replacement bundle's acquire_timeout.
    _fresh_clock_offset(app)
    exhausted = AlwaysExhaustedPool()
    app.state.taskq_pg_pool = exhausted
    saturated_resp = await _get(app, "/dead-letters")
    assert saturated_resp.status_code == 503
    assert saturated_resp.headers["Retry-After"] == "2"
    assert exhausted.timeouts == [0.2]


async def test_client_credential_reload_drops_retired_pool_for_reads_and_mutations(
    pg_dsn: str,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``TaskQ.reload_credentials()`` swaps the client's live pool; subsequent
    admin DLQ reads and mutations must use only the replacement pool."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    schema = module_pg_schema.schema_name
    first_entry = await _insert_entry(clean_pg_conn, schema, actor="reload-first")
    second_entry = await _insert_entry(clean_pg_conn, schema, actor="reload-second")

    created_pools: list[asyncpg.Pool] = []

    async def _make_pool() -> asyncpg.Pool:
        pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=2)
        created_pools.append(pool)
        return pool

    tq = TaskQ(pool_factory=_make_pool, schema=schema)
    await tq.open()
    try:
        app = FastAPI()
        bundle = create_router(client=tq)
        setup_admin_state(app, bundle)
        app.include_router(bundle.router)

        before_list = await _get(app, "/dead-letters")
        assert before_list.status_code == 200
        assert str(first_entry) in before_list.text
        token = before_list.cookies["taskq_csrf_token"]

        before_discard = await _post(
            app,
            f"/dead-letters/{first_entry}/discard",
            {"reason": "before reload"},
            token=token,
        )
        assert before_discard.status_code == 303

        old_pool = created_pools[0]
        await tq.reload_credentials()
        assert len(created_pools) == 2
        assert created_pools[1] is not old_pool

        after_list = await _get(app, "/dead-letters")
        assert after_list.status_code == 200
        assert str(second_entry) in after_list.text

        after_discard = await _post(
            app,
            f"/dead-letters/{second_entry}/discard",
            {"reason": "after reload"},
            token=token,
        )
        assert after_discard.status_code == 303
    finally:
        await tq.close()


@pytest.mark.parametrize(
    ("action", "data"),
    [
        pytest.param("redrive", {}, id="single-redrive"),
        pytest.param("discard", {"reason": "obsolete"}, id="single-discard"),
    ],
)
async def test_single_dlq_mutations_bound_saturated_backend_pool(
    action: str,
    data: dict[str, str],
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Single DLQ redrive and discard wrap the concrete ``PostgresBackend``
    worker pool with ``TASKQ_ADMIN_ACQUIRE_TIMEOUT``."""
    _enable_redrive(monkeypatch)
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.3")
    schema = module_pg_schema.schema_name
    entry_id = await _insert_entry(clean_pg_conn, schema, actor="single-saturated")
    exhausted = AlwaysExhaustedPool()
    backend = postgres_backend_for_pool(exhausted, schema)

    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)

    with structlog.testing.capture_logs() as logs:
        resp = await _post(app, f"/dead-letters/{entry_id}/{action}", data, token=token)

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "2"
    assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in resp.json()["detail"]
    assert exhausted.timeouts == [0.3]
    timeout_logs = [e for e in logs if e.get("event") == "pool-acquire-timeout"]
    assert len(timeout_logs) == 1
    assert timeout_logs[0]["role"] == "admin-mutation"
    assert timeout_logs[0]["acquire_timeout"] == 0.3


@pytest.mark.parametrize(
    ("url", "extra_data", "audit_action", "expected_verb"),
    [
        pytest.param("/dead-letters/redrive", {}, "dlq.redrive", "redrive", id="bulk-redrive"),
        pytest.param(
            "/dead-letters/discard",
            {"reason": "obsolete"},
            "dlq.discard",
            "discard",
            id="bulk-discard",
        ),
    ],
)
async def test_bulk_dlq_mutations_preserve_retry_after_and_audit_on_batch1_saturation(
    url: str,
    extra_data: dict[str, str],
    audit_action: str,
    expected_verb: str,
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A saturated backend pool on batch 1 returns 503 with ``Retry-After: 2``,
    preserves the bulk-failure detail, and records a ``failed_unknown`` audit row."""
    _enable_redrive(monkeypatch)
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.35")
    schema = module_pg_schema.schema_name
    await _insert_entry(clean_pg_conn, schema, actor="bulk-batch1-saturated")
    exhausted = AlwaysExhaustedPool()
    backend = postgres_backend_for_pool(exhausted, schema)

    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)

    with structlog.testing.capture_logs() as logs:
        resp = await _post(app, url, {"actor": "bulk-batch1-saturated", **extra_data}, token=token)

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "2"
    detail = resp.json()["detail"]
    assert f"The bulk {expected_verb} failed." in detail
    assert "re-check the list" in detail
    assert exhausted.timeouts == [0.35]
    assert any(
        e.get("event") == "pool-acquire-timeout"
        and e.get("role") == "admin-mutation"
        and e.get("acquire_timeout") == 0.35
        for e in logs
    )
    rows = await _audit_rows(module_pg_pool, schema, audit_action)
    assert len(rows) == 1
    assert _audit_detail(rows[0])["status"] == "failed_unknown"


@pytest.mark.parametrize(
    ("url", "extra_data", "audit_action", "expected_verb"),
    [
        pytest.param("/dead-letters/redrive", {}, "dlq.redrive", "redrive", id="bulk-redrive"),
        pytest.param(
            "/dead-letters/discard",
            {"reason": "obsolete"},
            "dlq.discard",
            "discard",
            id="bulk-discard",
        ),
    ],
)
async def test_bulk_dlq_mutations_preserve_batch1_progress_and_retry_after_on_batch2_timeout(
    url: str,
    extra_data: dict[str, str],
    audit_action: str,
    expected_verb: str,
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When batch 1 commits and batch 2 hits pool exhaustion, the response is
    503 with ``Retry-After: 2``, ``failed_unknown`` is audited, and batch 1's
    committed mutations stay intact."""
    _enable_redrive(monkeypatch)
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.4")
    schema = module_pg_schema.schema_name
    actor = f"bulk-batch2-{expected_verb}"
    # Seed 101 failed jobs + matching open dead-letter episodes so batch 1 (100 rows)
    # commits real mutations and batch 2 triggers checkout #2.
    await clean_pg_conn.execute(
        f"""
        WITH seeded_jobs AS (
            INSERT INTO "{schema}".jobs (
                id, actor, queue, payload, status, attempt, max_attempts,
                retry_kind, finished_at
            )
            SELECT
                pg_catalog.uuidv7(),
                $1,
                'default',
                '{{}}'::jsonb,
                'failed'::"{schema}".job_status,
                1,
                1,
                'transient',
                clock_timestamp()
            FROM generate_series(1, 101)
            RETURNING id, finished_at
        )
        INSERT INTO "{schema}".dead_letter_entries (
            source_job_id, source_attempt, source_finished_at, actor, queue,
            original_status, dlq_reason, entered_at
        )
        SELECT
            id, 1, finished_at, $1, 'default', 'failed', 'failed',
            clock_timestamp() + row_number() OVER () * interval '1 microsecond'
        FROM seeded_jobs
        """,  # noqa: S608  # Why: fixture-owned schema identifier; actor is $1-bound.
        actor,
    )
    failing_pool = FailAfterNCheckoutsPool(module_pg_pool, fail_on=2)
    backend = postgres_backend_for_pool(failing_pool, schema)

    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)

    resp = await _post(
        app,
        url,
        {"actor": actor, "limit": "101", **extra_data},
        token=token,
    )

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "2"
    assert f"The bulk {expected_verb} failed." in resp.json()["detail"]
    assert failing_pool.timeouts == [0.4, 0.4]

    open_remaining = await clean_pg_conn.fetchval(
        f"SELECT count(*) FROM \"{schema}\".dead_letter_entries WHERE actor = $1 AND state = 'open'",  # noqa: S608  # Why: fixture-owned schema identifier; actor is $1-bound.
        actor,
    )
    assert open_remaining == 1, (
        f"expected 100 committed in batch 1 and 1 open, got {open_remaining}"
    )

    rows = await _audit_rows(module_pg_pool, schema, audit_action)
    assert len(rows) == 1
    assert _audit_detail(rows[0])["status"] == "failed_unknown"


@pytest.mark.parametrize(
    ("url", "extra_data", "expected_summary"),
    [
        pytest.param(
            "/dead-letters/redrive",
            {},
            "Redrive finished: 1 redriven, 0 refused (1 examined).",
            id="bulk-redrive",
        ),
        pytest.param(
            "/dead-letters/discard",
            {"reason": "obsolete"},
            "Discard finished: 1 discarded.",
            id="bulk-discard",
        ),
    ],
)
async def test_bulk_dlq_post_rerender_uses_bounded_read_backend_on_saturated_admin_pool(
    url: str,
    extra_data: dict[str, str],
    expected_summary: str,
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """After a bulk DLQ mutation commits against a healthy backend pool, a
    saturated admin read pool bounds its checkout to ``TASKQ_ADMIN_ACQUIRE_TIMEOUT``
    and degrades the re-render into a truthful completed summary with a
    filter-preserving reload link rather than returning a misleading 503."""
    _enable_redrive(monkeypatch)
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.25")
    schema = module_pg_schema.schema_name
    backend = clean_jobs_app.backend
    entry = await _seed_failed_episode(backend)
    async with module_pg_pool.acquire() as conn:
        unrelated_id = await _insert_entry(conn, schema, actor="unrelated-actor")

    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend, base_path="/admin")
    # Force the clock-offset probe to be stale so the assertion below proves
    # the degraded branch skipped refresh_admin_clock_offset altogether.
    app.state.taskq_db_clock_offset.expires_at = 0.0
    exhausted_admin_pool = AlwaysExhaustedPool()
    app.state.taskq_pg_pool = exhausted_admin_pool

    with structlog.testing.capture_logs() as logs:
        resp = await _post(
            app,
            f"/admin{url}",
            {"actor": entry.actor, "limit": "5", **extra_data},
            token=token,
        )

    assert resp.status_code == 200
    assert expected_summary in resp.text
    assert "could not be refreshed because the admin database pool is temporarily unavailable" in (
        resp.text
    )
    assert "Re-check the list before retrying" in resp.text
    assert "No open dead letters match." not in resp.text
    reload_href = _link_href_by_text(resp.text, "Reload dead letters")
    assert reload_href == f"/admin/dead-letters?actor={entry.actor}&limit=5"

    # Only the targeted actor's episode closed; the unrelated episode remains open.
    assert [e.dead_letter_id for e in await _open_entries(backend)] == [unrelated_id]
    assert exhausted_admin_pool.timeouts
    assert set(exhausted_admin_pool.timeouts) == {0.25}
    assert any(
        e.get("event") == "pool-acquire-timeout"
        and e.get("role") == "admin-read"
        and e.get("acquire_timeout") == 0.25
        for e in logs
    )
    assert any(e.get("event") == "admin-dlq-post-mutation-list-unavailable" for e in logs)
    assert not any(e.get("event") == "admin-clock-offset-probe-failed" for e in logs)

    # Once the admin pool recovers, following the reload link stays scoped to
    # the operator's filters, page limit, and mounted base path.
    app.state.taskq_pg_pool = module_pg_pool
    reloaded = await _get(app, reload_href)
    assert reloaded.status_code == 200
    assert f'name="actor" type="text" value="{entry.actor}"' in reloaded.text
    assert 'name="limit" type="number" min="1" max="200" value="5"' in reloaded.text
    assert "No open dead letters match." in reloaded.text
    assert str(unrelated_id) not in reloaded.text


def test_degraded_dead_letters_render_requires_refresh_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rendering a degraded dead-letter list without ``refresh_list_url`` fails
    loudly instead of falling back to an unfiltered queue URL."""
    from taskq.settings import TaskQSettings
    from taskq.web.admin.dead_letters import _ListView, _render_list

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    settings = TaskQSettings.load(read_dotfiles=False)
    app = admin_app(AlwaysExhaustedPool(), "taskq")
    tmpl = app.state.taskq_templates
    degraded_view = _ListView(
        entries=[], next_page_url=None, installed=True, refresh_unavailable=True
    )

    with pytest.raises(ValueError, match="refresh_list_url"):
        _render_list(
            tmpl,
            view=degraded_view,
            filter_values={"actor": "billing"},
            limit=5,
            bulk_limit=100,
            summary=None,
            realtime_ctx=("polling", "polling mode"),
            csrf_token="a" * 64,
            settings=settings,
            backend_configured=True,
            refresh_list_url=None,
        )


async def test_bulk_post_refreshes_only_its_own_apps_clock_offset(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A bulk POST re-measures the posting app's offset and leaves a sibling
    app's cached measurement exactly as it was."""
    _enable_redrive(monkeypatch)
    schema = module_pg_schema.schema_name
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await failed_job(backend, worker_id)
    await failed_job(backend, worker_id)

    token = await admin_csrf_token(module_pg_pool, schema)
    posting = admin_app(module_pg_pool, schema, backend=backend)
    sibling = admin_app(module_pg_pool, schema, backend=backend)
    for app in (posting, sibling):
        app.state.taskq_db_clock_offset.seconds = 300.0
        app.state.taskq_db_clock_offset.expires_at = 0.0
    sibling_offset = sibling.state.taskq_db_clock_offset

    resp = await _post(
        posting,
        "/dead-letters/redrive",
        {"confirm_all_open": "on", "limit": "1"},
        token=token,
    )

    assert resp.status_code == 200, resp.text[:200]
    assert abs(posting.state.taskq_db_clock_offset.seconds) < 10.0, (
        "the posting app must re-measure its own offset before re-rendering"
    )
    assert (sibling_offset.seconds, sibling_offset.expires_at) == (300.0, 0.0), (
        "the sibling app's cached measurement must be untouched"
    )
