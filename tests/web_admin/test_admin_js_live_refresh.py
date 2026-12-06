"""Behavioural tests for the jobs page component in ``static/admin.js``.

The component is driven under Node with the browser surface it touches
stubbed (``document``, ``Alpine.data``, ``EventSource``, timers, ``fetch``),
so the assertions are on what the page does - which requests it issues and
when - not on the source text. Node is the only JS runtime the repository
has; the tests skip where it is absent on a developer machine, and fail
in CI, where the workflow installs Node so that a skip there would be
silent coverage loss.
"""

from __future__ import annotations

# ruff: noqa: S608  # Why: the one schema interpolation is a fixture-derived test
# identifier and every value is $-bound (the tests/web_admin/test_jobs.py header's
# own rule for the real-PG seeding this file carries).
import json
import os
import re
import shutil
import subprocess
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.testing.fixtures import ModulePgSchema

from ._fixtures import admin_app, admin_client

pytestmark = [pytest.mark.fastapi]

pytest.importorskip("fastapi")

ADMIN_JS = Path(__file__).resolve().parents[2] / "src" / "taskq" / "web" / "static" / "admin.js"


def _node_or_skip() -> str:
    node = shutil.which("node")
    if node is None:
        if os.environ.get("CI"):
            pytest.fail(
                "node is not on PATH in CI: the admin.js tests would skip silently; "
                "the workflow's setup-node step is missing or broken"
            )
        pytest.skip("admin.js behaviour is driven under Node")
    return node


requires_node = pytest.mark.skipif(
    shutil.which("node") is None and not os.environ.get("CI"),
    reason="admin.js behaviour is driven under Node",
)

# A minimal browser: Alpine registers the component factory; EventSource,
# setInterval and fetch record what the component does with them; the
# clock is virtual and advanced by the scenario.
_HARNESS = r"""
const fs = require("fs");
const src = fs.readFileSync(process.argv[process.argv.length - 2], "utf8");
const scenario = process.argv[process.argv.length - 1];

const log = [];
let components = {};
let listeners = {};
let now = 0;
let timers = [];
let nextTimer = 1;
let countResolvers = [];

global.window = { __taskqJobConfig: { tab: "live", liveOn: true, pollIntervalMs: 1000, basePath: "/admin" }, htmx: {} };
global.document = {
    addEventListener(name, fn) { listeners[name] = fn; },
    body: {
        addEventListener(name, fn) { listeners[name] = fn; },
        removeEventListener(name, fn) { if (listeners[name] === fn) delete listeners[name]; },
    },
    getElementById() { return { requestSubmit() { log.push("submit"); }, querySelector() { return null; } }; },
    querySelector(selector) {
        if (selector === "#job-table-container tbody") {
            return { querySelectorAll() { return [{}]; } };
        }
        return null;
    },
    createElement() { return { querySelector() { return null; } }; },
};
global.Alpine = { data(name, factory) { components[name] = factory; } };
// The stub form's fields: what the browser would submit from #job-filters.
// FormData yields them verbatim, the table-only live toggle included -
// stripping it is part of the count poll's contract, not the harness's job.
const FORM_FIELDS = [
    ["tab", "live"],
    ["live", "on"],
    ["actor", "send_email"],
    ["status", "failed"],
    ["error_class", "ValueError"],
];
global.FormData = class { *[Symbol.iterator]() { yield* FORM_FIELDS; } };
global.EventSource = class {
    constructor(url) { this.url = url; this.handlers = {}; log.push("sse-open:" + url); global.lastEventSource = this; }
    addEventListener(name, fn) { this.handlers[name] = fn; }
    close() { log.push("sse-close"); }
    emit(name, data) { this.handlers[name]({ data: JSON.stringify(data) }); }
};
global.setInterval = (fn, ms) => { const id = nextTimer++; timers.push({ id, fn, ms, due: now + ms }); return id; };
global.clearInterval = (id) => { timers = timers.filter((t) => t.id !== id); };
global.fetch = (url) => {
    log.push("fetch:" + url.split("?")[0]);
    log.push("qs:" + (url.split("?")[1] || ""));
    if (scenario === "out-of-order-count-responses" && url.includes("/jobs/count")) {
        const count = countResolvers.length + 1;
        return new Promise((resolve) => {
            countResolvers.push(() => resolve({ json: () => Promise.resolve({ count }) }));
        });
    }
    return { then() { return { then() { return { catch() {} }; } }; } };
};

// What htmx fires before issuing a request: the path is what the anchor or
// form declared (pagination links carry their cursor in the query string,
// form submits never do). Emits only if the component registered a listener.
function htmxRequest(params) {
    const qs = new URLSearchParams(params).toString();
    const fn = listeners["htmx:beforeRequest"];
    if (fn) fn({ detail: { requestConfig: { path: "/admin/jobs" + (qs ? "?" + qs : "") } } });
}

function htmxTableSwap() {
    const fn = listeners["htmx:afterSwap"];
    if (fn) fn({ detail: { target: { id: "job-table-container" } } });
}

function advance(ms) {
    const target = now + ms;
    while (true) {
        const due = timers.filter((t) => t.due <= target).sort((a, b) => a.due - b.due)[0];
        if (!due) break;
        now = due.due; due.due += due.ms; due.fn();
    }
    now = target;
}

if (scenario === "starts-paused") global.window.__taskqJobConfig.liveOn = false;
if (scenario === "poll-preserves-deep-linked-sort") {
    global.window.__taskqJobConfig.sort = "started_at";
    global.window.__taskqJobConfig.order = "asc";
}
if (scenario === "poll-preserves-deep-linked-cursor") {
    global.window.__taskqJobConfig.cursorAt = "";
    global.window.__taskqJobConfig.cursorId = "0198e2a7-9c1b-7c6a-b2f5-3f4a5b6c7d8e";
    global.window.__taskqJobConfig.cursorDir = "prev";
    global.window.__taskqJobConfig.sort = "started_at";
    global.window.__taskqJobConfig.order = "desc";
}
if (scenario === "archived-htmx-swap" || scenario === "out-of-order-count-responses") {
    global.window.__taskqJobConfig.tab = "archived";
}
new Function(src)();
listeners["alpine:init"]();
const page = components.jobsPage();
page.init();

if (scenario === "poll-while-sse-connected") {
    advance(3000);
} else if (scenario === "poll-preserves-cursor") {
    htmxRequest({ cursor_at: "2026-09-16T12:00:00", cursor_id: "j9", cursor_dir: "next" });
    advance(3000);
} else if (scenario === "poll-preserves-null-cursor") {
    htmxRequest({ cursor_at: "", cursor_id: "0198e2a7-9c1b-7c6a-b2f5-3f4a5b6c7d8e", cursor_dir: "next", sort: "started_at", order: "desc" });
    advance(3000);
} else if (scenario === "poll-preserves-deep-linked-sort") {
    advance(3000);
} else if (scenario === "poll-preserves-deep-linked-cursor") {
    advance(3000);
} else if (scenario === "filter-submit-repages") {
    htmxRequest({ cursor_at: "2026-09-16T12:00:00", cursor_id: "j9", cursor_dir: "next" });
    htmxRequest({});
    advance(3000);
} else if (scenario === "sse-forward-on-cursor-page") {
    htmxRequest({ cursor_at: "2026-09-16T12:00:00", cursor_id: "j9", cursor_dir: "next" });
    global.lastEventSource.emit("state_change", { type: "cancel", job_id: "j1", worker_id: "w1" });
} else if (scenario === "sse-payload-without-status") {
    global.lastEventSource.emit("state_change", { type: "cancel", job_id: "j1", worker_id: "w1" });
} else if (scenario === "sse-terminal-status-for-unlisted-row") {
    global.lastEventSource.emit("state_change", { job_id: "j1", status: "succeeded" });
} else if (scenario === "sse-error-keeps-polling") {
    global.lastEventSource.handlers["error"]();
    advance(2000);
} else if (scenario === "paused-freezes-the-table") {
    page.toggleLive();
    advance(3000);
    global.lastEventSource.emit("state_change", { type: "cancel", job_id: "j1", worker_id: "w1" });
} else if (scenario === "resume-reloads-and-restarts") {
    page.toggleLive();
    advance(3000);
    page.toggleLive();
    advance(2000);
} else if (scenario === "starts-paused") {
    // handled below: the page was initialised with liveOn=false
} else if (scenario === "count-poll-carries-the-filters") {
    page.refreshCount();
} else if (scenario === "archived-htmx-swap") {
    htmxTableSwap();
}
function finish() {
    log.push("pageRows:" + page.pageRows);
    log.push("totalCount:" + page.totalCount);
    log.push("polling:" + (page.pollTimer !== null) + " sse:" + (page.eventSource !== null));
    process.stdout.write(JSON.stringify(log));
}

if (scenario === "out-of-order-count-responses") {
    page.refreshCount();
    FORM_FIELDS.find(([name]) => name === "error_class")[1] = "TimeoutError";
    page.refreshCount();
    // The newer filter's response arrives first; the older response arrives last.
    countResolvers[1]();
    countResolvers[0]();
    setImmediate(finish);
} else {
    finish();
}
"""


def _drive(scenario: str) -> list[str]:
    node = _node_or_skip()
    # No per-spawn wall-clock deadline on purpose. The harness is fully
    # virtual (scripted fetches, stubbed timers, a synchronous log), so the
    # child's exit is the only event worth waiting for, and a fixed deadline
    # is a delay that races child startup, not a behaviour gate: under
    # co-tenant load (-n 4 plus a CPU/IO stressor) a starved Node startup
    # blew a 30s deadline and turned a behaviourally-correct pin red (the
    # same child runs in ~60ms of CPU once scheduled). A wedged child is
    # the suite-wide pytest-timeout budget's job (--timeout=300 in
    # addopts, every lane): it fails the hung test by name with a stack
    # dump instead of guessing a threshold no load condition can justify.
    result = subprocess.run(  # noqa: S603  # Why: fixed argv, no shell; the harness and scenario names are this file's own constants.
        [node, "-e", _HARNESS, "--", str(ADMIN_JS), scenario],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        # Surface the child's stderr: a harness crash (a stub drift, a
        # scenario typo) must name the JS error, not exit status 1.
        pytest.fail(
            f"the harness Node process exited {result.returncode} "
            f"(its stderr follows)\n{result.stderr}"
        )
    return json.loads(result.stdout)


def _count_query_string(log: list[str]) -> str:
    """The query string the count poll emitted (the request the browser makes)."""
    fetch_at = log.index("fetch:/admin/jobs/count")
    for entry in log[fetch_at + 1 :]:
        if entry.startswith("qs:"):
            return entry[3:]
    raise AssertionError(f"the count fetch logged no query string: {log}")


@pytest.mark.integration
@requires_node
async def test_the_count_poll_sends_the_filters_to_the_real_count_route(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The header's count poll, proven end to end: the query string
    ``refreshCount`` builds from ``#job-filters`` carries the operator's
    ``error_class``, leaves out the table-only ``live`` toggle, and is
    accepted by the real ``/jobs/count`` route with the filtered set's size.

    ``/jobs/count`` refuses parameters it does not count with, so a poll that
    kept sending ``live`` would be answered 400 on every tick and the header
    would silently freeze on its server-rendered number.
    """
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
            (new_uuid(), now, "ValueError"),
            # The decoy: a count that dropped the class filter returns 2.
            (new_uuid(), now, "TimeoutError"),
        ],
    )

    count_qs = _count_query_string(_drive("count-poll-carries-the-filters"))
    parsed = parse_qs(count_qs)
    assert parsed["error_class"] == ["ValueError"], count_qs
    assert "live" not in parsed, count_qs

    async with admin_client(admin_app(module_pg_pool, schema)) as client:
        response = await client.get(f"/jobs/count?{count_qs}")
    assert response.status_code == 200, response.text
    assert response.json() == {"count": 1}


@requires_node
def test_htmx_table_swap_refreshes_the_archived_count_and_page_rows() -> None:
    """Archived has no poll to repair a stale header after an HTMX filter
    submit: the table swap itself must refresh the count and the page's row
    count, carrying the current error_class and omitting the live toggle."""
    log = _drive("archived-htmx-swap")
    count_qs = _count_query_string(log)
    parsed = parse_qs(count_qs)
    assert parsed["tab"] == ["archived"]
    assert parsed["error_class"] == ["ValueError"]
    assert "live" not in parsed
    assert "pageRows:1" in log


@requires_node
def test_out_of_order_count_responses_cannot_restore_a_stale_filter_total() -> None:
    """A slower response for the previous filter must not overwrite the newer
    filter's count: archived has no later poll to repair that stale total."""
    log = _drive("out-of-order-count-responses")

    assert "totalCount:2" in log, log


@requires_node
def test_live_mode_keeps_polling_while_sse_is_connected() -> None:
    """The SSE channel only carries the cancel fast-path today; terminal
    writes and dispatch never NOTIFY it. Live mode must therefore keep the
    poll timer running so the table stays current, with SSE events only
    accelerating a refresh on top."""
    log = _drive("poll-while-sse-connected")
    assert "sse-open:/admin/sse/jobs" in log
    assert log.count("fetch:/admin/jobs") == 3, log


@requires_node
def test_poll_without_a_cursor_refreshes_page_one() -> None:
    """Without a cursor the poll refetches the unpaged first page: live mode
    keeps the table current from the operator's own vantage point."""
    log = _drive("poll-while-sse-connected")
    qs_entries = [e for e in log if e.startswith("qs:")]
    assert len(qs_entries) == 3, log
    assert all("cursor_at" not in q for q in qs_entries)


@requires_node
def test_table_poll_carries_the_error_class_filter() -> None:
    """Every live table refresh reads the filter form, so a triage view does
    not widen back to all error classes on the next poll."""
    log = _drive("poll-while-sse-connected")
    table_queries = [
        parse_qs(log[index + 1][3:])
        for index, entry in enumerate(log[:-1])
        if entry == "fetch:/admin/jobs" and log[index + 1].startswith("qs:")
    ]
    assert len(table_queries) == 3, log
    assert all(query.get("error_class") == ["ValueError"] for query in table_queries), log


@requires_node
def test_poll_while_on_a_cursor_page_fetches_that_page() -> None:
    """The poll runs unconditionally in live mode, so it must refetch the
    page the operator is on: the cursor synced from the last pagination
    click rides along on every poll fetch, and a reader on page two is
    never yanked back to page one."""
    log = _drive("poll-preserves-cursor")
    assert log.count("fetch:/admin/jobs") == 3, log
    for q in (e for e in log if e.startswith("qs:")):
        parsed = parse_qs(q[3:])
        assert parsed["cursor_at"] == ["2026-09-16T12:00:00"], log
        assert parsed["cursor_id"] == ["j9"], log
        assert parsed["cursor_dir"] == ["next"], log


@requires_node
def test_poll_preserves_a_nullable_sort_cursor() -> None:
    """A NULL sort key is a valid cursor whose empty value must survive the
    poll; dropping it silently returns the reader to the first page."""
    log = _drive("poll-preserves-null-cursor")

    table_queries = [
        parse_qs(log[index + 1][3:], keep_blank_values=True)
        for index, entry in enumerate(log[:-1])
        if entry == "fetch:/admin/jobs" and log[index + 1].startswith("qs:")
    ]
    assert len(table_queries) == 3, log
    for query in table_queries:
        assert query["cursor_at"] == [""], log
        assert query["cursor_id"] == ["0198e2a7-9c1b-7c6a-b2f5-3f4a5b6c7d8e"], log
        assert query["cursor_dir"] == ["next"], log
        assert query["sort"] == ["started_at"], log
        assert query["order"] == ["desc"], log


def test_jobs_page_supplies_the_deep_linked_sort_to_live_refresh(
    make_app: Callable[..., Any],
) -> None:
    """The served page, not only the Node fixture, seeds the ordering that
    refreshTable puts back into every poll."""
    response = make_app().get("/jobs", params={"sort": "started_at", "order": "asc"})

    assert response.status_code == 200
    match = re.search(r"window\.__taskqJobConfig = (\{.*?\});", response.text, re.S)
    assert match is not None
    assert 'sort: "started_at"' in match.group(1)
    assert 'order: "asc"' in match.group(1)


@requires_node
def test_poll_preserves_a_deep_linked_sort() -> None:
    """A sorted first page must not snap back to created_at on its first
    poll; the server emits the active ordering for exactly this deep link."""
    log = _drive("poll-preserves-deep-linked-sort")

    table_queries = [
        parse_qs(log[index + 1][3:])
        for index, entry in enumerate(log[:-1])
        if entry == "fetch:/admin/jobs" and log[index + 1].startswith("qs:")
    ]
    assert len(table_queries) == 3, log
    for query in table_queries:
        assert query["sort"] == ["started_at"], log
        assert query["order"] == ["asc"], log


def test_jobs_page_supplies_a_deep_linked_cursor_to_live_refresh(
    make_app: Callable[..., Any],
) -> None:
    """A reload of the URL HTMX pushed must seed the cursor as well as the
    ordering; otherwise the first poll silently serves page one."""
    response = make_app().get(
        "/jobs",
        params={
            # The nullable parser accepts an omitted value as the NULL seam;
            # the config must echo the applied empty value, not null.
            "cursor_id": "0198e2a7-9c1b-7c6a-b2f5-3f4a5b6c7d8e",
            "cursor_dir": "prev",
            "sort": "started_at",
            "order": "desc",
        },
    )

    assert response.status_code == 200
    match = re.search(r"window\.__taskqJobConfig = (\{.*?\});", response.text, re.S)
    assert match is not None
    assert 'cursorAt: ""' in match.group(1)
    assert 'cursorId: "0198e2a7-9c1b-7c6a-b2f5-3f4a5b6c7d8e"' in match.group(1)
    assert 'cursorDir: "prev"' in match.group(1)


@requires_node
def test_poll_preserves_a_deep_linked_nullable_cursor() -> None:
    """The initial cursor survives every poll, including an empty NULL sort
    key and a backward walk, rather than only cursors learned from clicks."""
    log = _drive("poll-preserves-deep-linked-cursor")

    table_queries = [
        parse_qs(log[index + 1][3:], keep_blank_values=True)
        for index, entry in enumerate(log[:-1])
        if entry == "fetch:/admin/jobs" and log[index + 1].startswith("qs:")
    ]
    assert len(table_queries) == 3, log
    for query in table_queries:
        assert query["cursor_at"] == [""], log
        assert query["cursor_id"] == ["0198e2a7-9c1b-7c6a-b2f5-3f4a5b6c7d8e"], log
        assert query["cursor_dir"] == ["prev"], log
        assert query["sort"] == ["started_at"], log
        assert query["order"] == ["desc"], log


@requires_node
def test_a_request_without_a_cursor_is_the_explicit_repage() -> None:
    """A submit that carries no cursor (a filter change, a tab switch, the
    live toggle) clears the cursor: re-paginating is the operator's own
    action, so the poll goes back to fetching page one."""
    log = _drive("filter-submit-repages")
    qs_entries = [e for e in log if e.startswith("qs:")]
    assert len(qs_entries) == 3, log
    assert all("cursor_at" not in q for q in qs_entries)


@requires_node
def test_sse_refresh_forward_does_not_reset_the_cursor_page() -> None:
    """A state change the client cannot apply locally refreshes forward only
    when no cursor is active: on a cursor page the poll already refreshes
    the operator's page in place, and a cursor-less refresh from here would
    swap page one under the reader."""
    log = _drive("sse-forward-on-cursor-page")
    assert log.count("fetch:/admin/jobs") == 0, log


@requires_node
def test_sse_payload_without_status_refreshes_the_table() -> None:
    """A payload that names a job but carries no ``status`` (the cancel
    NOTIFY) means the row changed in a way the client cannot apply locally:
    the truth is on the server, so the table is refreshed."""
    log = _drive("sse-payload-without-status")
    assert log.count("fetch:/admin/jobs") == 1, log
    # The one refresh is a page-one fetch: with no cursor active (the
    # operator never paginated), the SSE-driven refresh must not
    # manufacture one - a cursor-less refresh is the page's own vantage
    # point, and this is the exact complement of the cursor-page pin
    # (where the refresh is left to the poll that carries the cursor).
    qs_entries = [e for e in log if e.startswith("qs:")]
    assert len(qs_entries) == 1, log
    assert all("cursor_at" not in q and "cursor_id" not in q for q in qs_entries), log


@requires_node
def test_sse_terminal_status_for_unlisted_row_refreshes_the_table() -> None:
    """A terminal transition for a job not in the table means the listing's
    membership changed (a filter on active statuses no longer matches it, or
    it now belongs on a terminal filter), so the table is refreshed rather
    than the event being dropped."""
    log = _drive("sse-terminal-status-for-unlisted-row")
    assert log.count("fetch:/admin/jobs") == 1, log


@requires_node
def test_sse_error_leaves_the_stream_to_reconnect_and_keeps_polling() -> None:
    """An EventSource error is not the end of the stream: the browser's own
    reconnect is left to run (closing it here made a proxy idle timeout or a
    server restart permanent), and the poll that was running all along
    carries the page meanwhile."""
    log = _drive("sse-error-keeps-polling")
    assert "sse-close" not in log
    assert log.count("sse-open:/admin/sse/jobs") == 1
    assert log.count("fetch:/admin/jobs") == 2, log
    assert log[-1] == "polling:true sse:true"


@requires_node
def test_paused_freezes_the_table() -> None:
    """Paused means the table stays as the operator left it: the poll
    stops, SSE is closed, and nothing - not even a late event on the old
    stream - fetches the table."""
    log = _drive("paused-freezes-the-table")
    assert "sse-close" in log
    assert log.count("fetch:/admin/jobs") == 0, log
    assert log[-1] == "polling:false sse:false"


@requires_node
def test_resuming_reloads_the_table_and_restarts_live_refresh() -> None:
    """Resuming reloads the table immediately (whatever changed while it
    was frozen), reconnects SSE and restarts the poll."""
    log = _drive("resume-reloads-and-restarts")
    assert log.count("sse-open:/admin/sse/jobs") == 2
    assert "submit" in log
    # The two fetches are both after the resume: none while paused, and
    # both downstream of the reload (the submit) - the frozen window
    # fetched nothing and the resumed page's cadence starts from the
    # reload, not alongside or before it.
    assert log.count("fetch:/admin/jobs") == 2, log
    submit_at = log.index("submit")
    assert log[submit_at + 1 :].count("fetch:/admin/jobs") == 2, log
    assert log[-1] == "polling:true sse:true"


@requires_node
def test_a_page_opened_paused_starts_frozen() -> None:
    """``live=off`` in the URL (the form's own state) opens the page with
    neither the poll nor SSE running."""
    log = _drive("starts-paused")
    assert "sse-open:/admin/sse/jobs" not in log
    assert log[-1] == "polling:false sse:false"
