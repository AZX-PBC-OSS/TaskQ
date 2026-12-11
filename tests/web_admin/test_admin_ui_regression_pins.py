"""Behavioural regression pins for the repaired admin-UI defects.

Every test here is the mutation-checked teeth of one repair: revert the
repair and the pin reds. The pins drive the served pages and their served
JS.

The shipped deployments never passed a backend to ``create_router``, so
every backend-mediated mutation button (cancel / retry / run-now)
posted to a route that answered 503. A deployment
with no backend must not RENDER the dead buttons at all (the templates
read the bundle off the render context).

``TASKQ_ADMIN_ACTIONS_ENABLED=false`` (the default) still rendered every
action form, and the POST refusal came out as a CSRF error (the CSRF
dependency ran before the enabled-check) - a config state reported as a
token problem. The enabled-check now runs first with an actionable
message, and disabled deployments render a banner and no forms.
"""

# ruff: noqa: S608  # Why: every schema interpolation is a fixture-derived test
# identifier, and every value is $-bound (the tests/web_admin/test_batch_detail_pg.py
# header's own rule for the real-PG seeding this file carries).

from __future__ import annotations

import json
import re
import shutil
import subprocess
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import asyncpg
import httpx
import pytest

from taskq._ids import new_uuid

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from taskq.testing.fixtures import ModulePgSchema
from taskq.web.admin import create_router, setup_admin_state

from . import ServedPage, StubPool
from ._fixtures import UnreachablePgPool

pytestmark = [pytest.mark.fastapi]

requires_node = pytest.mark.skipif(
    shutil.which("node") is None, reason="the JS behaviour is driven under Node"
)

_ACTIONS_BANNER = "Actions are disabled on this deployment (TASKQ_ADMIN_ACTIONS_ENABLED=false)"


# ── the real-PG tier ─────────────────────────────────────────────────────
#
# The page pins drive the served pages over the module's real pool (the
# tests/test_web_admin_integration.py pattern): the job rows, history
# rows, bucket rows, event rows and audit rows they render are real rows.


async def _seed_pending_job(conn: asyncpg.Connection, schema: str) -> Any:
    """One pending live job (the cancel form's condition is met)."""
    jid = new_uuid()
    await conn.execute(
        f"""INSERT INTO "{schema}".jobs (
                id, actor, queue, payload, payload_schema_ver, max_attempts,
                retry_kind, status, priority, attempt, metadata,
                created_at, scheduled_at)
            VALUES ($1, 'test_actor', 'default', '{{}}'::jsonb, 1, 3,
                'transient', 'pending', 0, 0, '{{}}'::jsonb, now(), now())""",
        jid,
    )
    return jid


def _admin_app(pool: asyncpg.Pool, schema: str, **router_kwargs: object) -> FastAPI:
    bundle = create_router(pool, schema=schema, base_path="", **router_kwargs)
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    return app


@asynccontextmanager
async def _client(
    pool: asyncpg.Pool, schema: str, **router_kwargs: object
) -> AsyncGenerator[Any, None]:
    app = _admin_app(pool, schema, **router_kwargs)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as c:
        yield c


def _actions_env(monkeypatch: pytest.MonkeyPatch, actions_enabled: bool | None) -> None:
    """``actions_enabled=None`` keeps the deployment default (the setting is
    absent from the env) - the exact configuration every fresh deployment
    ships with."""
    if actions_enabled is None:
        monkeypatch.delenv("TASKQ_ADMIN_ACTIONS_ENABLED", raising=False)
    else:
        monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", str(actions_enabled).lower())
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")


# ── no backend on the bundle → the backend-mediated buttons must not render ─────


async def test_job_detail_without_backend_renders_no_backend_buttons(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """backend=None (the shipped default): no Cancel/Retry forms at all.

    Every backend-mediated route answers 503 from that deployment, so a
    rendered button is a dead button - the templates must consult the
    bundle the render context carries and hide them. Actions are ENABLED
    here so the absence is attributable to the backend gate alone (the
    disabled-actions case hides the buttons for a different reason)."""
    _actions_env(monkeypatch, True)
    schema = module_pg_schema.schema_name
    jid = await _seed_pending_job(clean_pg_conn, schema)
    async with _client(module_pg_pool, schema) as c:
        resp = await c.get(f"/jobs/{jid}")
    assert resp.status_code == 200
    html = resp.text
    assert "Cancel Job" not in html, "a deployment with no backend rendered a dead Cancel button"
    assert "Retry Job" not in html, "a deployment with no backend rendered a dead Retry button"


async def test_job_detail_with_backend_renders_the_buttons(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The control: with a backend (and actions enabled) the buttons render."""
    from . import StubBackend

    _actions_env(monkeypatch, True)
    schema = module_pg_schema.schema_name
    jid = await _seed_pending_job(clean_pg_conn, schema)
    async with _client(module_pg_pool, schema, backend=StubBackend()) as c:
        resp = await c.get(f"/jobs/{jid}")
    assert resp.status_code == 200
    assert "Cancel Job" in resp.text


# ── disabled actions → no forms, one banner, an actionable POST refusal ──────


async def test_job_detail_with_actions_disabled_renders_no_forms_and_one_banner(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Default settings: the deployment cannot act, so no action form
    renders and one banner says why (with the setting's name, so the
    operator knows the knob)."""
    _actions_env(monkeypatch, None)
    schema = module_pg_schema.schema_name
    jid = await _seed_pending_job(clean_pg_conn, schema)
    async with _client(module_pg_pool, schema) as c:
        resp = await c.get(f"/jobs/{jid}")
    assert resp.status_code == 200
    html = resp.text
    assert "Cancel Job" not in html
    assert "Retry Job" not in html
    assert _ACTIONS_BANNER in html
    assert html.count(_ACTIONS_BANNER) == 1, "the disabled-actions banner must render once"


async def test_disabled_actions_post_is_refused_actionably_before_csrf(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """POST to a mutation route on a disabled deployment: the refusal names
    the setting, and it wins over the CSRF check (a config state is safe
    to answer before any token validation; the token still guards when
    enabled)."""
    _actions_env(monkeypatch, None)
    schema = module_pg_schema.schema_name
    jid = await _seed_pending_job(clean_pg_conn, schema)
    async with _client(module_pg_pool, schema) as c:
        resp = await c.post(f"/jobs/{jid}/cancel", data={"reason": "nope"})
    assert resp.status_code == 403
    assert "TASKQ_ADMIN_ACTIONS_ENABLED" in resp.text, (
        f"the refusal must be the actionable config message, got: {resp.text[:200]}"
    )
    assert "CSRF" not in resp.text, "the enabled-check must run BEFORE the CSRF check"


async def test_enabled_actions_post_still_requires_csrf(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The reorder must not weaken the token: with actions enabled, a POST
    without a token is still refused by the CSRF guard."""
    from . import StubBackend

    _actions_env(monkeypatch, True)
    schema = module_pg_schema.schema_name
    jid = await _seed_pending_job(clean_pg_conn, schema)
    async with _client(module_pg_pool, schema, backend=StubBackend()) as c:
        resp = await c.post(f"/jobs/{jid}/cancel", data={"reason": "nope"})
    assert resp.status_code == 403
    assert "CSRF" in resp.text


# The shipped examples' backend wiring is exercised through their real apps:
# the embedded trigger's lifespan smoke asserts its live Backend, and the
# compose stack cancels a job through the sidecar's admin route.


# ── the live progress nodes carry the server template's classes ──────────

_REALTIME_JS = (
    Path(__file__).resolve().parents[2] / "src" / "taskq" / "web" / "static" / "realtime.js"
)

# Drives realtime.js under Node. The timeline is pre-seeded with one
# server-rendered snapshot entry (the class string job_detail.html renders)
# and the poll answers a changed snapshot, so the first live event must
# replace the snapshot entry (no stale twin) with nodes carrying the same
# Tailwind classes the template renders.
_REALTIME_PROGRESS_HARNESS = r"""
const fs = require("fs");
const src = fs.readFileSync(process.argv[process.argv.length - 1], "utf8");

const dom = [];
const created = [];

// job_detail.html's config island: the driver's only source for its URL
// prefix and poll cadence (the pump below ticks at that cadence).
const POLL_MS = 1000;
const jobDetailConfig = {
    textContent: JSON.stringify({ basePath: "", pollIntervalMs: POLL_MS }),
};

const serverEntry = {
    _name: "server-entry",
    className: "progress-event bg-slate-50 dark:bg-slate-800 border border-slate-200 dark:border-slate-700 rounded p-3",
    remove() {
        dom.push("remove:server-entry");
        timeline.children = timeline.children.filter((c) => c !== serverEntry);
    },
    style: { width: "40%" },
    textContent: "",
};

const timeline = {
    children: [serverEntry],
    get firstChild() { return this.children[0] ?? null; },
    removeChild(child) {
        this.children = this.children.filter((c) => c !== child);
        child.remove();
    },
    querySelectorAll(sel) {
        if (sel === ".progress-event") return this.children.filter((c) => String(c.className).includes("progress-event"));
        return [];
    },
    appendChild(child) { dom.push(`timeline-append:${child._name}`); this.children.push(child); },
};

function makeNode(tag) {
    const node = {
        _name: `${tag}${created.length}`,
        className: "",
        children: [],
        style: { width: "" },
        appendChild(child) { this.children.push(child); },
        remove() { dom.push(`remove:${this._name}`); },
    };
    let text = "";
    Object.defineProperty(node, "textContent", {
        get() { return text; },
        set(v) { text = v; dom.push(`text:${node._name}=${v}`); },
    });
    created.push(node);
    return node;
}

const section = {
    attrs: { "data-job-id": "j1", "data-progress-seq": "1", "data-progress-state": JSON.stringify({ percent: 40, step: "old" }) },
    getAttribute(k) { return this.attrs[k]; },
};

global.document = {
    addEventListener(name, fn) { if (name === "DOMContentLoaded") fn(); },
    getElementById(id) {
        if (id === "progress-timeline") return timeline;
        if (id === "progress-section") return section;
        if (id === "taskq-job-detail-config") return jobDetailConfig;
        return null;
    },
    querySelector(sel) { return sel === ".taskq-badge" ? { getAttribute() { return "polling"; }, setAttribute() {}, textContent: "" } : null; },
    createElement(tag) { return makeNode(tag); },
};

// The poll's first tick: a changed snapshot (percent 40 -> 70).
let polled = false;
global.fetch = async (url) => {
    if (String(url).endsWith("/state")) polled = true;
    return {
        status: 200,
        json: () => Promise.resolve({ status: "running", progress_seq: 2, progress_state: { percent: 70, step: "new", detail: "d", ts: "2026-01-01T00:00:00Z" } }),
        headers: { get() { return '"2"'; } },
    };
};
global.EventSource = class { addEventListener() {} close() {} };
// Virtual timers: the pump fires a due timer on setImmediate, so the
// poll's promise chain drains between fires - and the bootstrap's own
// setInterval(startPolling) registration order is honored (pollingActive
// is set BEFORE the first fire, the production order).
let now = 0;
let timers = [];
let nextTimer = 1;
global.setInterval = (fn, ms) => { const id = nextTimer++; timers.push({ id, fn, ms, due: now + ms }); return id; };
global.clearInterval = (id) => { timers = timers.filter((t) => t.id !== id); };

async function drain(target) {
    while (true) {
        const due = timers.filter((t) => t.due <= target).sort((a, b) => a.due - b.due)[0];
        if (!due) break;
        now = due.due;
        due.due += due.ms;
        due.fn();
        await new Promise((r) => setImmediate(r));
    }
    now = target;
    await new Promise((r) => setImmediate(r));
    await new Promise((r) => setImmediate(r));
}

async function main() {
    new Function(src)();
    await drain(now + POLL_MS * 2);
    const live = created.filter((n) => String(n.className).includes("progress-event"));
    process.stdout.write(JSON.stringify({
        dom,
        liveClasses: live.map((n) => n.className),
        created: created.map((n) => n.className),
        timelineChildren: timeline.children.map((c) => c._name),
    }));
}

main();
"""


@requires_node
def test_live_progress_entry_uses_the_server_templates_classes() -> None:
    """Styling half of the live-progress pin: the first live progress event renders with the
    same Tailwind classes the server template renders the snapshot entry
    with - the visible bar (track + fill), not an unstyled skeleton."""
    node = shutil.which("node")
    assert node is not None
    result = subprocess.run(  # noqa: S603  # Why: fixed argv, no shell; the harness and path are this file's own constants.
        [node, "-e", _REALTIME_PROGRESS_HARNESS, "--", str(_REALTIME_JS)],
        capture_output=True,
        text=True,
        check=True,
    )
    out = json.loads(result.stdout)
    classes = " ".join(out["created"])
    assert "bg-slate-50 dark:bg-slate-800" in classes, out["created"]
    assert "flex-1 h-2 bg-slate-200 dark:bg-slate-700 rounded-full overflow-hidden" in classes
    assert "h-full bg-blue-500 rounded-full" in classes


@requires_node
def test_first_live_event_replaces_the_server_rendered_snapshot() -> None:
    """Twin half of the live-progress pin: the first live event REPLACES the server-rendered
    snapshot entry - appending next to it froze the boot snapshot above
    the live bar forever (the stale twin)."""
    node = shutil.which("node")
    assert node is not None
    result = subprocess.run(  # noqa: S603  # Why: fixed argv, no shell; the harness and path are this file's own constants.
        [node, "-e", _REALTIME_PROGRESS_HARNESS, "--", str(_REALTIME_JS)],
        capture_output=True,
        text=True,
        check=True,
    )
    out = json.loads(result.stdout)
    assert "remove:server-entry" in out["dom"], out["dom"]
    assert out["timelineChildren"].count("server-entry") == 0
    assert len(out["liveClasses"]) == 1, out["liveClasses"]


# ── the Alpine tab race ───────────────────────────────────────────────────

_ADMIN_JS = Path(__file__).resolve().parents[2] / "src" / "taskq" / "web" / "static" / "admin.js"

_TAB_SWITCH_HARNESS = r"""
const fs = require("fs");
const src = fs.readFileSync(process.argv[process.argv.length - 1], "utf8");

const log = [];
const components = {};

const tabInput = { name: "tab", value: "live" };
const liveInput = { name: "live", value: "on" };
const form = {
    requestSubmit() { log.push(`submit:tab=${tabInput.value}:live=${liveInput.value}`); },
    querySelector(sel) {
        if (sel === 'input[name="tab"]') return tabInput;
        if (sel === 'input[name="live"]') return liveInput;
        return null;
    },
};

global.window = { htmx: {} };
const statusIsland = { textContent: JSON.stringify({ chip: {}, text: {}, badgeBase: "" }) };
const jobConfigIsland = { textContent: JSON.stringify({ tab: "live", liveOn: true, pollIntervalMs: 1000, basePath: "/admin" }) };
global.document = {
    addEventListener(name, fn) { if (name === "alpine:init") fn(); },
    body: { addEventListener() {}, removeEventListener() {} },
    getElementById(id) {
        if (id === "taskq-status-classes") return statusIsland;
        if (id === "taskq-job-config") return jobConfigIsland;
        return id === "job-filters" ? form : null;
    },
    querySelector() { return null; },
    createElement() { return { querySelector() { return null; } }; },
};
global.Alpine = { data(name, factory) { components[name] = factory; } };
global.FormData = class { *[Symbol.iterator]() {} };
global.EventSource = class { addEventListener() {} close() {} };
global.setInterval = () => 1;
global.clearInterval = () => {};
global.fetch = () => ({ then() { return { then() { return { catch() {} }; } }; } });

new Function(src)();
const page = components["jobsPage"]();
page.init();
// The operator clicks each tab through the zero-argument handlers the CSP
// template binds: the SUBMITTED tab parameter must be the tab they clicked,
// not the one they were on.
page.switchToArchived();
page.switchToLive();
process.stdout.write(JSON.stringify(log));
"""


@requires_node
def test_tab_click_wrappers_submit_the_clicked_tab_not_the_previous_one() -> None:
    """The CSP click handlers reach switchTab, which sets the hidden input
    DIRECTLY before requestSubmit - Alpine's :value binding flushes
    asynchronously, so submitting without that sync would carry the PREVIOUS
    tab and render (and keep polling) the tab the operator just left."""
    node = shutil.which("node")
    assert node is not None
    result = subprocess.run(  # noqa: S603
        [node, "-e", _TAB_SWITCH_HARNESS, "--", str(_ADMIN_JS)],
        capture_output=True,
        text=True,
        check=True,
    )
    log = json.loads(result.stdout)
    assert log == [
        "submit:tab=archived:live=on",
        "submit:tab=live:live=on",
    ], log


# ── one source for the status colors ──────────────────────────────────────


def test_status_classes_blob_is_served_from_the_single_python_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The chrome renders the status→class maps into the inert JSON island,
    from the same dict the status_badge macro renders badges from."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    bundle = create_router(StubPool())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    html = bundle.templates.get_template("_base.html").render(
        realtime_mode="polling", mode_label="polling mode", suppress_refresh=True
    )
    island = re.search(
        r'<script id="taskq-status-classes" type="application/json">(.*?)</script>',
        html,
        re.S,
    )
    assert island is not None, "the chrome must render the status-classes JSON island"
    classes = json.loads(island.group(1))
    assert classes["chip"]["failed"] == "bg-red-100 text-red-700 dark:bg-red-900 dark:text-red-300"
    assert classes["text"]["failed"] == "text-red-600 dark:text-red-400"
    assert classes["badgeBase"].startswith("inline-flex items-center px-2 py-0.5 rounded-full")
    macro = bundle.templates.from_string(
        "{% from '_partials/job_card.html' import status_badge %}{{ status_badge('failed') }}"
    ).render()
    assert "bg-red-100 text-red-700 dark:bg-red-900 dark:text-red-300" in macro


_STATUS_MAP_HARNESS = r"""
const fs = require("fs");
const src = fs.readFileSync(process.argv[process.argv.length - 2], "utf8");
const mode = process.argv[process.argv.length - 1];

const components = {};
const island = { textContent: "" };
if (mode === "with-map") {
    // A status the JS has never heard of, from the server's own map.
    island.textContent = JSON.stringify({
        chip: { weird: "bg-teal-100 text-teal-700 dark:bg-teal-900 dark:text-teal-300" },
        text: { weird: "text-teal-600 dark:text-teal-400" },
        badgeBase: "inline-flex items-center px-2 py-0.5 rounded-full text-xs font-medium ",
    });
} else {
    // An island that maps nothing: any class the page still answers for
    // "failed" here would be a hand-maintained copy, not the server's map.
    island.textContent = JSON.stringify({ chip: {}, text: {}, badgeBase: "" });
}
global.window = { htmx: {} };
const jobConfigIsland = { textContent: JSON.stringify({ tab: "live", liveOn: true, pollIntervalMs: 1000, basePath: "/admin" }) };
global.document = {
    addEventListener(name, fn) { if (name === "alpine:init") fn(); },
    body: { addEventListener() {}, removeEventListener() {} },
    getElementById(id) {
        if (id === "taskq-status-classes") return island;
        if (id === "taskq-job-config") return jobConfigIsland;
        if (id === "job-filters") return { requestSubmit() {}, querySelector() { return null; } };
        // The page's shared status island is absent on /jobs: a page element
        // that is not scripted here is absent, as admin.js's lookups expect.
        return null;
    },
    querySelector() { return null; },
    createElement() { return { querySelector() { return null; } }; },
};
global.Alpine = { data(name, factory) { components[name] = factory; } };

new Function(src)();
const combobox = components["statusCombobox"]();
const page = components["jobsPage"]();
// The live-badge path: a state_change event's status renders through
// BADGE_CLASSES.
const badge = { textContent: "", className: "" };
const row = {
    setAttribute() {},
    querySelector(sel) { return sel === "[data-status-badge]" ? badge : null; },
};
global.document.querySelector = function (sel) {
    return sel === 'tr[data-job-id="j9"]' ? row : null;
};
page.liveOn = true;
page.handleStateChange({ job_id: "j9", status: "weird" });
process.stdout.write(JSON.stringify({
    chip: combobox.chipColor("weird"),
    text: combobox.statusColor("weird"),
    badge: badge.className,
}));
"""


@requires_node
def test_admin_js_derives_its_status_maps_from_the_server_island() -> None:
    """The three JS maps are DERIVED views of the server's island - a
    status that exists only in the server map still renders correctly."""
    node = shutil.which("node")
    assert node is not None
    result = subprocess.run(  # noqa: S603
        [node, "-e", _STATUS_MAP_HARNESS, "--", str(_ADMIN_JS), "with-map"],
        capture_output=True,
        text=True,
        check=True,
    )
    out = json.loads(result.stdout)
    assert out["chip"] == "bg-teal-100 text-teal-700 dark:bg-teal-900 dark:text-teal-300", out
    assert out["text"] == "text-teal-600 dark:text-teal-400", out
    assert out["badge"] == (
        "inline-flex items-center px-2 py-0.5 rounded-full text-xs font-medium "
        "bg-teal-100 text-teal-700 dark:bg-teal-900 dark:text-teal-300"
    ), out


@requires_node
def test_admin_js_has_no_hand_maintained_status_map_fallback() -> None:
    """Mutation tooth of the derived-maps pin: with an island that maps
    nothing, the maps answer NOTHING even for "failed" - there is no
    hardcoded copy left to fall back to (the four maps died)."""
    node = shutil.which("node")
    assert node is not None
    result = subprocess.run(  # noqa: S603
        [node, "-e", _STATUS_MAP_HARNESS, "--", str(_ADMIN_JS), "empty-map"],
        capture_output=True,
        text=True,
        check=True,
    )
    out = json.loads(result.stdout)
    assert out["chip"] == "", out
    assert out["text"] == "", out
    assert out["badge"] == "", out


# ── the combobox's CSP-safe option views ───────────────────────────────────

_COMBOBOX_HARNESS = r"""
const scriptPath = process.argv[process.argv.length - 2];
const payload = JSON.parse(process.argv[process.argv.length - 1]);

const components = {};
const islands = {
    "taskq-status-classes": { textContent: payload.statusClasses },
    "taskq-job-config": { textContent: payload.jobConfig },
};
global.window = { htmx: {} };
global.document = {
    addEventListener(name, fn) { if (name === "alpine:init") fn(); },
    body: { addEventListener() {}, removeEventListener() {} },
    getElementById(id) { return islands[id] || null; },
    querySelector() { return null; },
    createElement() { return { querySelector() { return null; } }; },
};
global.Alpine = { data(name, factory) { components[name] = factory; } };
global.FormData = class { *[Symbol.iterator]() {} };
global.EventSource = class { addEventListener() {} close() {} };
global.setInterval = () => 1;
global.clearInterval = () => {};
global.fetch = () => ({ then() { return { then() { return { catch() {} }; } }; } });

require(scriptPath);
const combo = components["statusCombobox"]();
const page = components["jobsPage"]();

const focused = [];
const triggerEl = { focus() { focused.push("trigger"); } };
const chipsEl = {
    querySelectorAll(selector) {
        if (selector !== "[data-status-chip-remove]") return [];
        return combo.visibleSelectedOptions.map((opt) => ({
            dataset: { status: opt.name },
            focus() { focused.push(`chip:${opt.name}`); },
        }));
    },
};
combo.$refs = { trigger: triggerEl, chips: chipsEl };
combo.$nextTick = (fn) => fn();

const state = () => ({
    selected: combo.selected.slice(),
    visibleChipNames: combo.visibleSelectedOptions.map((o) => o.name),
    displayText: combo.displayText,
    showSelectedChips: combo.showSelectedChips,
    showOverflowBadge: combo.showOverflowBadge,
    overflowBadgeText: combo.overflowBadgeText,
    // The selection the hidden status inputs submit (one per selected
    // status): the form's values are this view of `selected`, not the
    // dropdown's display rows.
    submitted: combo.submittedOptions.map((o) => o.name),
});
const out = { initial: state() };

// The option view the x-for renders: one object per status, carrying its
// own checked state and text class so the template needs a dot path only.
out.optionForFailed = combo.statusOptions.find((o) => o.name === "failed");
out.optionNames = combo.statusOptions.map((o) => o.name);
out.chipForFailed = combo.visibleSelectedOptions.find((o) => o.name === "failed");

// Ticking an option's checkbox (the event carries the clicked control).
combo.toggleFromEvent({ currentTarget: { value: "succeeded" } });
out.afterCheck = state();
out.checkedAfterCheck = combo.statusOptions.find((o) => o.name === "succeeded").selected;

// Removing a chip reads the status off the clicked chip button.
combo.removeFromEvent({ currentTarget: { dataset: { status: "failed" } } });
out.afterChipRemove = state();
out.chipNamesAfterRemove = combo.visibleSelectedOptions.map((o) => o.name);

combo.selectActive();
out.active = state();
combo.selectTerminal();
out.terminal = state();
combo.selectNone();
out.none = state();
combo.selectAll();
out.all = state();

// The exact display boundary: up to 3 chips render inline; beyond 3 the
// first 3 stay visible and the badge counts only the remaining overflow.
combo.selected = ["pending", "scheduled", "running"];
out.atChipLimit = state();
combo.selected = ["pending", "scheduled", "running", "succeeded"];
out.firstOverflow = state();
combo.selected = ["pending", "scheduled", "running", "succeeded", "failed"];
out.overflow = state();

// Focus restoration on chip removal: surviving chip at same index, then new
// last chip when removing the end, then trigger when the final chip goes.
focused.length = 0;
combo.selected = ["pending", "scheduled", "running"];
combo.removeFromEvent({ currentTarget: { dataset: { status: "scheduled" } } });
combo.removeFromEvent({ currentTarget: { dataset: { status: "running" } } });
combo.removeFromEvent({ currentTarget: { dataset: { status: "pending" } } });
out.focusTrail = focused.slice();

combo.toggleOpen();
out.openAfterToggle = combo.open;
combo.closeOpen();
out.openAfterClose = combo.open;

// The jobs page's own live controls, read as the template binds them.
page.tab = "live"; page.liveOn = true;
out.live = {
    liveTabClass: page.liveTabClass,
    archivedTabClass: page.archivedTabClass,
    isLiveTab: page.isLiveTab,
    isPaused: page.isPaused,
    liveInputValue: page.liveInputValue,
    liveToggleClass: page.liveToggleClass,
    liveKnobClass: page.liveKnobClass,
    liveLabelClass: page.liveLabelClass,
    liveLabelText: page.liveLabelText,
};
page.tab = "archived"; page.liveOn = false;
out.archivedPaused = {
    liveTabClass: page.liveTabClass,
    archivedTabClass: page.archivedTabClass,
    isLiveTab: page.isLiveTab,
    isPaused: page.isPaused,
    liveInputValue: page.liveInputValue,
    liveToggleClass: page.liveToggleClass,
    liveKnobClass: page.liveKnobClass,
    liveLabelClass: page.liveLabelClass,
    liveLabelText: page.liveLabelText,
};
process.stdout.write(JSON.stringify(out));
"""


def _drive_combobox(make_app: Any, *, params: dict[str, Any] | None = None) -> dict[str, Any]:
    node = shutil.which("node")
    assert node is not None
    response = make_app().get(
        "/jobs",
        params={"status": ["failed", "running"]} if params is None else params,
    )
    assert response.status_code == 200, response.text[:400]
    page = ServedPage()
    page.feed(response.text)
    page.close()
    payload = {
        "statusClasses": page.island("taskq-status-classes"),
        "jobConfig": page.island("taskq-job-config"),
    }
    result = subprocess.run(  # noqa: S603  # Why: fixed argv, no shell; the harness and path are this file's own constants.
        [
            node,
            "--disallow-code-generation-from-strings",
            "-e",
            _COMBOBOX_HARNESS,
            "--",
            str(_ADMIN_JS),
            json.dumps(payload),
        ],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


@requires_node
def test_status_combobox_options_carry_their_own_checked_state_and_classes(
    make_app: Any,
) -> None:
    """The CSP build cannot evaluate `statusColor(option.name)`: each x-for
    row renders a per-option object that carries its label, its checked state
    and its text class, and each chip carries its chip class. Ticking a
    checkbox and removing a chip both read the clicked control off the event,
    because a CSP expression passes no arguments."""
    out = _drive_combobox(make_app)

    assert out["initial"]["selected"] == ["failed", "running"]
    assert out["optionForFailed"] == {
        "name": "failed",
        "selected": True,
        "textClass": "text-red-600 dark:text-red-400",
    }, out["optionForFailed"]
    assert "succeeded" in out["optionNames"]
    assert out["chipForFailed"] == {
        "name": "failed",
        "chipClass": "bg-red-100 text-red-700 dark:bg-red-900 dark:text-red-300",
        "removeLabel": "Remove failed",
    }, out["chipForFailed"]

    # A checkbox tick adds the status and marks that row checked.
    assert "succeeded" in out["afterCheck"]["selected"], out["afterCheck"]
    assert out["checkedAfterCheck"] is True
    # A chip removal drops it.
    assert out["afterChipRemove"]["selected"] == ["running", "succeeded"], out["afterChipRemove"]
    assert out["chipNamesAfterRemove"] == ["running", "succeeded"]
    # The submitted status list is the selection itself, so the page posts
    # exactly what the operator picked.
    assert out["initial"]["submitted"] == ["failed", "running"]
    assert out["afterChipRemove"]["submitted"] == out["afterChipRemove"]["selected"]


@requires_node
def test_status_combobox_presets_and_summary_follow_the_selection(make_app: Any) -> None:
    """The preset buttons replace the selection wholesale (Active, Terminal,
    Clear, All) and the button's summary follows it: the page has no
    expression to compute either."""
    out = _drive_combobox(make_app)

    assert out["active"]["selected"] == ["pending", "scheduled", "running"]
    assert out["terminal"]["selected"] == [
        "succeeded",
        "failed",
        "cancelled",
        "crashed",
        "abandoned",
    ]
    assert out["none"]["selected"] == []
    assert out["none"]["displayText"] == "All statuses"
    assert out["none"]["submitted"] == out["all"]["selected"]
    assert len(out["all"]["selected"]) == 8
    assert out["all"]["displayText"] == "All statuses"
    assert out["initial"]["displayText"] == "failed, running"


@requires_node
def test_status_combobox_keeps_three_visible_chips_and_counts_only_the_overflow(
    make_app: Any,
) -> None:
    """Up to 3 selected statuses render inline; beyond 3 the first 3 chips
    remain visible and removable while the sibling badge counts only the
    remainder (3 visible + "+N more" == total selected)."""
    out = _drive_combobox(make_app)

    assert out["initial"]["showSelectedChips"] is True
    assert out["initial"]["visibleChipNames"] == ["failed", "running"]
    assert out["initial"]["showOverflowBadge"] is False
    assert out["atChipLimit"]["showSelectedChips"] is True
    assert out["atChipLimit"]["visibleChipNames"] == ["pending", "scheduled", "running"]
    assert out["atChipLimit"]["showOverflowBadge"] is False
    assert out["firstOverflow"]["showSelectedChips"] is True
    assert out["firstOverflow"]["visibleChipNames"] == ["pending", "scheduled", "running"]
    assert out["firstOverflow"]["showOverflowBadge"] is True
    assert out["firstOverflow"]["overflowBadgeText"] == "+1 more"
    assert out["overflow"]["showSelectedChips"] is True
    assert out["overflow"]["visibleChipNames"] == ["pending", "scheduled", "running"]
    assert out["overflow"]["showOverflowBadge"] is True
    assert out["overflow"]["overflowBadgeText"] == "+2 more"
    assert out["all"]["showSelectedChips"] is True
    assert len(out["all"]["visibleChipNames"]) == 3
    assert out["all"]["showOverflowBadge"] is True
    assert out["all"]["overflowBadgeText"] == "+5 more"
    assert out["none"]["showSelectedChips"] is False
    assert out["none"]["visibleChipNames"] == []
    assert out["none"]["showOverflowBadge"] is False


@requires_node
def test_status_combobox_restores_keyboard_focus_on_chip_removal(make_app: Any) -> None:
    """Removing a status chip must not drop focus to document.body: focus moves
    to the next surviving chip (or the new last chip), and returns to the
    combobox trigger once the last chip is removed."""
    out = _drive_combobox(make_app)
    assert out["focusTrail"] == ["chip:running", "chip:pending", "trigger"], out["focusTrail"]


@requires_node
def test_jobs_page_live_controls_are_bound_to_derived_state(make_app: Any) -> None:
    """Every class and label the live controls render is a component
    property: the CSP build resolves `liveTabClass` but cannot evaluate the
    ternary it replaced."""
    out = _drive_combobox(make_app)

    live, paused = out["live"], out["archivedPaused"]
    assert "border-blue-500" in live["liveTabClass"]
    assert "border-blue-500" not in live["archivedTabClass"]
    assert "border-blue-500" in paused["archivedTabClass"]
    assert "border-blue-500" not in paused["liveTabClass"]
    assert live["isLiveTab"] is True and paused["isLiveTab"] is False
    assert live["isPaused"] is False and paused["isPaused"] is True
    assert live["liveInputValue"] == "on" and paused["liveInputValue"] == "off"
    assert live["liveToggleClass"] == "bg-blue-600"
    assert paused["liveToggleClass"] == "bg-slate-300 dark:bg-slate-600"
    assert live["liveKnobClass"] == "translate-x-4"
    assert paused["liveKnobClass"] == "translate-x-0"
    assert "text-green-600" in live["liveLabelClass"]
    assert live["liveLabelText"].endswith("Live")
    assert paused["liveLabelText"].endswith("Paused")


# ── the a11y attributes ─────────────────────────────────────────────────────


def test_status_combobox_carries_a11y_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The status combobox announces its state on every page that renders it:
    aria-expanded tracks the Alpine `open` flag, the trigger points at the popup
    it discloses, its accessible name is the visible caption plus the visible
    selection summary (an aria-label would discard both), and the no-JS control
    is a label-bound select rather than an orphan."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    bundle = create_router(StubPool())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    client = TestClient(app)
    for page, native_id in (("/jobs", "job-filter-status"), ("/history", "history-filter-status")):
        html = client.get(page).text
        assert ':aria-expanded="open"' in html, page
        assert f'aria-controls="{native_id}-options"' in html, page
        assert f'aria-labelledby="{native_id}-label {native_id}-summary"' in html, page
        assert 'aria-label="Filter by status"' not in html, (
            f"{page}: an invisible name would override the visible caption and "
            "selection summary a screen reader should hear"
        )
        assert f'<span id="{native_id}-label"' in html, page
        assert f'<span id="{native_id}-summary"' in html, page
        assert f'<div id="{native_id}-options" role="group"' in html, page
        assert f'<label for="{native_id}"' in html, page
        assert f'<select id="{native_id}" name="status" multiple' in html, page


def test_row_view_action_carries_an_accessible_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The jobs table's row-view action is an icon-only link: without an
    aria-label it reads as an empty link to a screen reader."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    bundle = create_router(StubPool())  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    source = bundle.templates.loader.get_source(bundle.templates, "_partials/job_table.html")[0]  # pyright: ignore[reportOptionalMemberAccess]  # Why: PackageLoader.get_source is not None for a bundled template.
    assert 'aria-label="View job {{ job.id }}"' in source


# ── the Postgres-unreachable handler ─────────────────────────────────────


def _make_broken_pg_app(monkeypatch: pytest.MonkeyPatch) -> TestClient:
    """An admin app whose PG is unreachable - the deployment the
    Postgres-unreachable pins run against."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    pool = UnreachablePgPool()
    bundle = create_router(pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    return TestClient(app, raise_server_exceptions=False)


def test_pg_down_html_routes_render_the_branded_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With Postgres unreachable, an HTML page request renders the
    branded error page (a 503 that says the queue database is unreachable
    and retries itself), never a bare wall."""
    client = _make_broken_pg_app(monkeypatch)
    resp = client.get("/queues", headers={"Accept": "text/html"})
    assert resp.status_code == 503
    assert "unreachable" in resp.text
    assert '<meta http-equiv="refresh"' in resp.text, "the branded page must retry itself"
    assert "TaskQ Admin" in resp.text, "the branded page must be the portal's own chrome"


def test_pg_down_json_routes_get_the_503_envelope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A JSON route answers the machine envelope + Retry-After, so
    monitors and scripts get a status to react to."""
    client = _make_broken_pg_app(monkeypatch)
    resp = client.get("/jobs/count")
    assert resp.status_code == 503
    assert resp.json() == {"detail": "postgres_unavailable"}
    assert resp.headers.get("retry-after") is not None


# ── The server boot order: the handlers must survive a real lifespan ─────
# Both orders build the middleware stack through ``app.__call__``: uvicorn
# hands the app the lifespan scope first, and ``TestClient``'s context
# manager sends that same scope the same way - Starlette builds the stack
# before the host's lifespan body (where the setup_admin_state contract
# puts these registrations) has run one line. Entering a ``TestClient``
# context reproduces that order while holding the lifespan open for every
# request in the block, so these tests pin the handlers' visibility in the
# stack the lifespan scope built, against the live startup state.


def _make_server_ordered_app(monkeypatch: pytest.MonkeyPatch) -> FastAPI:
    """The wiring the embedding contract prescribes (docs + admin_app.py):
    ``setup_admin_state`` runs inside the host's lifespan."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    app = FastAPI()

    @app.get("/lifespan-state")
    async def lifespan_state(request: Request) -> dict[str, str]:  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator.
        return {"state": request.app.state.lifespan_state}

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncGenerator[None]:
        application.state.lifespan_state = "open"
        try:
            assert application.middleware_stack is not None, (
                "the boot-order tripwire: the lifespan scope must reach "
                "app.__call__ before this body runs, so the stack is built "
                "before setup_admin_state registers anything"
            )
            bundle = create_router(UnreachablePgPool())
            setup_admin_state(application, bundle)
            application.include_router(bundle.router)
            yield
        finally:
            application.state.lifespan_state = "closed"

    app.router.lifespan_context = lifespan
    return app


def test_the_branded_400_survives_the_server_boot_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The branded 400 under the server's boot order: the lifespan-scope middleware
    snapshot must not strand the error handlers in dead code.

    Live (compose sidecar, uvicorn): a refused status filter answered the
    JSON envelope - every handler ``setup_admin_state`` registered was
    invisible, because the stack had been built for the lifespan scope
    before they existed. The registration must end up IN the stack a
    request is served by, while the requests themselves run against the
    live lifespan (the server's own order), not a torn-down one.
    """
    app = _make_server_ordered_app(monkeypatch)

    with TestClient(app) as client:
        state = client.get("/lifespan-state")
        assert state.json() == {"state": "open"}, "requests must execute while the lifespan is live"

        resp = client.get("/jobs", params={"status": "pendng"}, headers={"Accept": "text/html"})
        assert resp.status_code == 400, resp.text[:200]
        assert resp.headers.get("content-type", "").startswith("text/html"), (
            f"a browser's bad filter must render the error page under the "
            f"server's boot order, got: {resp.status_code} {resp.text[:200]}"
        )
        assert "pendng" in resp.text

    assert app.state.lifespan_state == "closed", (
        "the lifespan must run its teardown when the client context exits"
    )


def test_the_branded_503_survives_the_server_boot_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The branded 503 under the server's boot order: PG unreachable + a browser ask
    renders the self-retrying branded page, never the bare 500 wall - with
    the requests running against the live lifespan."""
    app = _make_server_ordered_app(monkeypatch)

    with TestClient(app) as client:
        state = client.get("/lifespan-state")
        assert state.json() == {"state": "open"}, "requests must execute while the lifespan is live"

        resp = client.get("/queues", headers={"Accept": "text/html"})
        assert resp.status_code == 503, resp.text[:200]
        assert resp.headers.get("content-type", "").startswith("text/html")
        assert "unreachable" in resp.text

    assert app.state.lifespan_state == "closed", (
        "the lifespan must run its teardown when the client context exits"
    )


# ── HTML-wanting requests get rendered error pages ───────────────────────


async def test_missing_job_renders_a_404_page_not_a_json_wall(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A job id that does not exist renders the error page for a
    browser; the JSON shape stays for the API-ish routes."""

    _actions_env(monkeypatch, None)
    schema = module_pg_schema.schema_name
    missing = new_uuid()
    async with _client(module_pg_pool, schema) as c:
        resp = await c.get(f"/jobs/{missing}", headers={"Accept": "text/html"})
        assert resp.status_code == 404
        assert "TaskQ Admin" in resp.text
        assert "Job not found" in resp.text
        # The JSON contract is intact for non-HTML wants:
        resp_json = await c.get(f"/jobs/{missing}")
    assert resp_json.status_code == 404
    assert resp_json.json() == {"detail": "Job not found"}


async def test_bad_filter_renders_a_400_page_naming_the_accepted_values(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A bogus status filter renders the 400 page whose body carries
    the refusal's detail (which already names the accepted set)."""
    _actions_env(monkeypatch, None)
    schema = module_pg_schema.schema_name
    async with _client(module_pg_pool, schema) as c:
        resp = await c.get("/history", params={"status": "bogus"}, headers={"Accept": "text/html"})
    assert resp.status_code == 400
    assert resp.headers.get("content-type", "").startswith("text/html"), (
        "a browser's bad filter must render the error page, not a JSON wall"
    )
    assert "bogus" in resp.text
    assert "succeeded" in resp.text, "the accepted status list must ride the page"


async def test_malformed_uuid_renders_a_422_page(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A path parameter FastAPI cannot parse (a non-UUID job id) is a
    rendered 422 page for a browser, not the raw JSON validation dump."""
    _actions_env(monkeypatch, None)
    schema = module_pg_schema.schema_name
    async with _client(module_pg_pool, schema) as c:
        resp = await c.get("/jobs/not-a-uuid", headers={"Accept": "text/html"})
    assert resp.status_code == 422
    assert "TaskQ Admin" in resp.text


async def test_api_ish_routes_stay_json_on_validation_errors(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The machine-route boundary: /jobs/count and /jobs/api/* never
    render HTML - a script's 422 stays JSON."""
    _actions_env(monkeypatch, None)
    schema = module_pg_schema.schema_name
    async with _client(module_pg_pool, schema) as c:
        resp = await c.get("/jobs/api/job/not-a-uuid/state")
    assert resp.status_code == 422
    assert resp.headers.get("content-type", "").startswith("application/json")


# ── the direction-aware prev/next pair on history + queue detail ─────


async def _seed_history_rows(conn: asyncpg.Connection, schema: str, count: int) -> None:
    """*count* terminal rows for the history walk, half archived (the
    union's two sides), finished minutes apart."""
    base = datetime(2026, 1, 1, tzinfo=UTC)
    for i in range(count):
        archived = i % 2 == 0
        table = "jobs_archive" if archived else "jobs"
        row_ts = base + timedelta(minutes=i)
        if archived:
            sql = f"""INSERT INTO "{schema}".{table} (
                    id, actor, queue, payload, max_attempts, retry_kind, status,
                    attempt, metadata, created_at, scheduled_at, started_at,
                    finished_at, archived_at, expire_at)
                VALUES ($1, $2, 'default', '{{}}'::jsonb, 3, 'transient',
                    'succeeded'::"{schema}".job_status, 1, '{{}}'::jsonb,
                    $3, $3, $3, $3, $4, $5)"""
            args: list[object] = [
                new_uuid(),
                f"actor_{i}",
                row_ts,
                base + timedelta(hours=2),
                base + timedelta(days=365),
            ]
        else:
            sql = f"""INSERT INTO "{schema}".{table} (
                    id, actor, queue, payload, max_attempts, retry_kind, status,
                    attempt, metadata, created_at, scheduled_at, started_at,
                    finished_at)
                VALUES ($1, $2, 'default', '{{}}'::jsonb, 3, 'transient',
                    'succeeded'::"{schema}".job_status, 1, '{{}}'::jsonb,
                    $3, $3, $3, $3)"""
            args = [new_uuid(), f"actor_{i}", row_ts]
        await conn.execute(sql, *args)


def _make_history_app(pool: asyncpg.Pool, schema: str) -> FastAPI:
    return _admin_app(pool, schema)


async def test_history_page_reached_by_a_cursor_renders_a_previous_link(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """History pagination: a paged-into page carries a Previous link that walks
    BACKWARD (cursor_dir=prev). The one-way pagination defect: the page
    only ever rendered Next, so an operator who paged deep had to walk
    the browser back button through stale filters to return."""
    schema = module_pg_schema.schema_name
    await _seed_history_rows(clean_pg_conn, schema, 51)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=_make_history_app(module_pg_pool, schema)),
        base_url="http://test",
    ) as c:
        cursor = f"cursor_at=2026-01-01T00%3A25%3A00%2B00%3A00&cursor_created=2026-01-01T00%3A25%3A00%2B00%3A00&cursor_id={new_uuid()}"
        resp = await c.get(f"/history?{cursor}&cursor_dir=next", headers={"Accept": "text/html"})
    assert resp.status_code == 200
    assert "cursor_dir=prev" in resp.text, (
        "a paged-into history page must render a Previous link (the "
        "direction-aware pair), got a one-way page"
    )


async def test_first_history_page_renders_previous_as_disabled(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The unpaged first page has no previous - the control renders
    disabled, not absent (the pair's shape matches the jobs table's). The
    page is paged-INTO-able (a full page of rows, a Next below it), so the
    pair renders with Previous disabled."""
    schema = module_pg_schema.schema_name
    await _seed_history_rows(clean_pg_conn, schema, 51)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=_make_history_app(module_pg_pool, schema)),
        base_url="http://test",
    ) as c:
        resp = await c.get("/history", headers={"Accept": "text/html"})
    assert resp.status_code == 200
    assert 'aria-disabled="true"' in resp.text


# ── the jobs-table header counts the filtered set ─────────────────────


async def test_jobs_header_shows_the_range_with_the_total(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The header renders the "1-N of M" range server-side (the count
    over the same filters the rows came from) instead of a bare page-row
    number the footer duplicated."""
    schema = module_pg_schema.schema_name
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=_make_history_app(module_pg_pool, schema)),
        base_url="http://test",
    ) as c:
        resp = await c.get("/jobs", headers={"Accept": "text/html"})
    assert resp.status_code == 200
    assert "1\u20130 of 0" in resp.text, "the header must carry the 1-N of M range from the count"


async def test_jobs_footer_no_longer_duplicates_the_count(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The pagination footer's page-only "Showing N results" is gone
    (the header owns the count; two numbers read as two contradicting
    counts)."""
    schema = module_pg_schema.schema_name
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=_make_history_app(module_pg_pool, schema)),
        base_url="http://test",
    ) as c:
        resp = await c.get("/jobs", headers={"Accept": "text/html"})
    assert resp.status_code == 200
    assert "Showing 0 results" not in resp.text


async def test_jobs_count_route_applies_the_tag_filter(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The /jobs/count route honors every filter the /jobs page honors - the
    header's "of N" must describe the filtered set. A NUL in a tag is the
    clean 400 the shared parser gives (before the route grew the filter,
    the parameter was dropped in silence)."""
    schema = module_pg_schema.schema_name
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=_make_history_app(module_pg_pool, schema)),
        base_url="http://test",
    ) as c:
        resp = await c.get("/jobs/count", params={"tags": "\x00"})
    assert resp.status_code == 400, (
        "the count route dropped the tags filter (the header's 'of N' "
        "would have counted the UNFILTERED set)"
    )


_FRAGMENT_TOTAL_HARNESS = r"""
const fs = require("fs");
const src = fs.readFileSync(process.argv[process.argv.length - 1], "utf8");

const log = [];
const components = {};

const tabInput = { name: "tab", value: "live" };
const liveInput = { name: "live", value: "on" };
const form = {
    requestSubmit() {},
    querySelector() { return null; },
};
const tableContainer = { outerHTML: "" };

// The served poll response: the real fragment shape, carrying the filtered
// total the server computed for those rows.
const SERVED_FRAGMENT = '<div id="job-table-container" tabindex="-1" data-total="3210"></div>';

global.window = { htmx: {} };
const statusIsland = { textContent: JSON.stringify({ chip: {}, text: {}, badgeBase: "" }) };
const jobConfigIsland = { textContent: JSON.stringify({ tab: "live", liveOn: true, pollIntervalMs: 1000, basePath: "/admin", totalCount: 0 }) };
global.document = {
    addEventListener(name, fn) { if (name === "alpine:init") fn(); },
    body: { addEventListener() {}, removeEventListener() {} },
    getElementById(id) {
        if (id === "job-filters") return form;
        if (id === "job-table-container") return tableContainer;
        if (id === "taskq-status-classes") return statusIsland;
        if (id === "taskq-job-config") return jobConfigIsland;
        return null;
    },
    querySelector() { return null; },
    createElement() {
        return {
            _html: "",
            set innerHTML(v) { this._html = v; },
            get innerHTML() { return this._html; },
            // An honest parsed fragment: the container exists only if the
            // served html put one there, and getAttribute reads the same
            // html a real DOM element would.
            querySelector(sel) {
                if (sel !== "#job-table-container") return null;
                if (!/<div[^>]*id="job-table-container"/.test(this._html)) return null;
                const html = this._html;
                return {
                    get outerHTML() { return html; },
                    getAttribute(name) {
                        if (name !== "data-total") return null;
                        const m = html.match(/data-total="([^"]*)"/);
                        return m ? m[1] : null;
                    },
                };
            },
        };
    },
};
global.Alpine = { data(name, factory) { components[name] = factory; } };
global.FormData = class { *[Symbol.iterator]() {} };
global.EventSource = class { addEventListener() {} close() {} };
global.setInterval = () => 1;
global.clearInterval = () => {};

global.fetch = (url) => {
    log.push("fetch:" + url.split("?")[0]);
    log.push("qs:" + (url.split("?")[1] || ""));
    return { then(f1) { const v = f1({ text() { return SERVED_FRAGMENT; } }); return { then(f2) { if (f2) f2(v); return { catch() {} }; }, catch() { return { catch() {} }; } }; }, catch() { return { catch() {} }; } };
};

async function main() {
    new Function(src)();
    const page = components["jobsPage"]();
    page.init();
    page.refreshTable();
    for (let i = 0; i < 5; i++) await new Promise((r) => setImmediate(r));
    process.stdout.write(JSON.stringify({ log, range: page.rangeText, total: page.totalCount }));
}

main();
"""


@requires_node
def test_admin_js_refreshes_the_total_from_the_swapped_fragment() -> None:
    """The header-count contract's live-poll half: after every table refresh
    the header's count comes from the swapped fragment's data-total (the
    server's own filtered count for exactly those rows), with zero
    /jobs/count requests, and the range text renders "1-N of M" from it."""
    node = shutil.which("node")
    assert node is not None
    result = subprocess.run(  # noqa: S603  # Why: fixed argv, no shell; the harness and path are this file's own constants.
        [node, "-e", _FRAGMENT_TOTAL_HARNESS, "--", str(_ADMIN_JS)],
        capture_output=True,
        text=True,
        check=True,
    )
    out = json.loads(result.stdout)
    log = out["log"]
    assert "fetch:/admin/jobs" in log, log
    assert "fetch:/admin/jobs/count" not in log, log
    assert "tab=" in log[log.index("fetch:/admin/jobs") + 1], (
        "the table poll must carry the same filters"
    )
    assert out["total"] == 3210, "the fragment's total must land on the component"
    assert out["range"] == "1\u20130 of 3,210", out["range"]


# ── rate-limit buckets outside this process's registry render read-only ─────


class _RLRedisPipeline:
    """Pipeline stub: every command queues, execute answers empty results."""

    def hgetall(self, key: str) -> _RLRedisPipeline:
        return self

    def get(self, key: str) -> _RLRedisPipeline:
        return self

    def zcard(self, key: str) -> _RLRedisPipeline:
        return self

    async def execute(self) -> list[dict[str, str]]:
        # One result per queued command (the page's strict zip demands it).
        return [{}]


class _RLRedis:
    """Redis stub whose every read comes back empty — the
    bucket-has-no-Redis-state shape. ``pipeline()`` hands back a
    pipeline whose ``hgetall``, ``get`` and ``zcard`` all queue and whose
    ``execute()`` answers one empty result per queued command, so every
    bucket the rate-limits page reads resolves to no state at all (the
    empty-state cell renders, not a leaked ``{}`` dict repr and not an
    error). The Redis read itself has no PG sibling - no database can
    answer a Redis read - so this stub is the honest stand-in for it."""

    def pipeline(self) -> _RLRedisPipeline:
        return _RLRedisPipeline()


async def _seed_worker_published_bucket(
    conn: asyncpg.Connection, schema: str, *, name: str
) -> None:
    """One worker-published bucket row (the registry in this process has
    no primitive for it) - the dead-Reset-button shape."""
    await conn.execute(
        f"""INSERT INTO "{schema}".rate_limit_buckets (bucket_name, kind, state)
            VALUES ($1, 'token_bucket', '"active"'::jsonb)""",
        name,
    )


async def _rate_limits_client(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
    *,
    allow_reset: bool,
    redis: object | None = None,
) -> Any:
    from taskq.ratelimit.registry import RateLimitRegistry

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET", str(allow_reset).lower())
    bundle = create_router(
        module_pg_pool,
        schema=module_pg_schema.schema_name,
        base_path="",
        rate_limit_registry=RateLimitRegistry(),
        backend=None,
        redis_client=redis,
    )
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


async def test_rate_limit_reset_disabled_renders_no_reset_buttons(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The reset gate itself: without TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET
    no Reset control renders at all (the regression control)."""
    await _seed_worker_published_bucket(
        clean_pg_conn, module_pg_schema.schema_name, name="keyed:worker-published"
    )
    async with await _rate_limits_client(
        module_pg_pool, module_pg_schema, monkeypatch, allow_reset=False
    ) as c:
        resp = await c.get("/rate-limits")
    assert resp.status_code == 200
    assert "/reset" not in resp.text


async def test_registry_absent_bucket_renders_read_only_no_dead_reset(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A bucket that exists only as worker-published PG state (the
    registry in THIS process has no primitive) renders read-only - the
    reset route answers 404 for it, so a rendered button is a dead one."""
    await _seed_worker_published_bucket(
        clean_pg_conn, module_pg_schema.schema_name, name="keyed:worker-published"
    )
    async with await _rate_limits_client(
        module_pg_pool, module_pg_schema, monkeypatch, allow_reset=True
    ) as c:
        resp = await c.get("/rate-limits")
    assert resp.status_code == 200
    row = resp.text[resp.text.index("keyed:worker-published") :]
    assert "/reset" not in row[:2000], (
        "a bucket not in this process's registry must not render a Reset "
        "button (the route would answer 404)"
    )
    assert "managed by the worker process" in row[:2000]


# ── the empty redis-state cell is an em-dash ─────────────────────────────


async def test_empty_redis_state_cell_renders_an_em_dash(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A bucket with no Redis state renders an em-dash in the cell -
    the Python dict repr ({}) that leaked before is a debugging artifact,
    not a value."""
    await _seed_worker_published_bucket(
        clean_pg_conn, module_pg_schema.schema_name, name="keyed:worker-published"
    )
    async with await _rate_limits_client(
        module_pg_pool, module_pg_schema, monkeypatch, allow_reset=False, redis=_RLRedis()
    ) as c:
        resp = await c.get("/rate-limits")
    assert resp.status_code == 200
    assert "Redis State" in resp.text, "the control: the redis column rendered"
    assert "{}" not in resp.text, "the raw dict repr must not render as a cell value"


# ── the job-detail timestamps are humanized, absolute in title ──────────


async def _seed_job_with_event_and_audit(conn: asyncpg.Connection, schema: str) -> Any:
    """One pending job with a real ledger event and a real audit row - the
    two timelines the detail page humanizes."""
    jid = await _seed_pending_job(conn, schema)
    occurred = datetime(2026, 1, 1, tzinfo=UTC)
    await conn.execute(
        f"""INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail)
            VALUES ($1, $2, 'state_change', '{{}}'::jsonb)""",
        jid,
        occurred,
    )
    await conn.execute(
        f"""INSERT INTO "{schema}".admin_audit (
                occurred_at, principal_subject, action, target_type, target_id,
                reason, detail)
            VALUES ($2, 'op@example.com', 'job.cancel', 'job', $1, 'operator',
                '{{}}'::jsonb)""",
        str(jid),
        occurred,
    )
    return jid


async def test_job_detail_humanizes_the_event_log_and_audit_trail(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The event log and the audit trail render the humanized age
    (the same time_ago filter the lists use) with the absolute instant in
    the title attribute - the two raw ISO columns read as noise where
    every other page says '9 months ago'."""
    _actions_env(monkeypatch, None)
    schema = module_pg_schema.schema_name
    jid = await _seed_job_with_event_and_audit(clean_pg_conn, schema)
    async with _client(module_pg_pool, schema) as c:
        resp = await c.get(f"/jobs/{jid}")
    assert resp.status_code == 200
    html = resp.text
    assert html.count('title="2026-01-01T00:00:00') >= 2, (
        "the absolute instant must ride the title attribute (the tooltip)"
    )
    assert re.search(r">\d+ months? ago<", html), (
        "the event log / audit trail cells must render the humanized age"
    )


def test_job_card_dead_time_ago_macro_is_deleted() -> None:
    """Cleanup pin: the dead time_ago MACRO in job_card.html (a shadow of
    the factory's real time_ago FILTER every template actually uses) is
    gone - a second definition of the same name is a drift trap."""
    from pathlib import Path

    source = (
        Path(__file__).resolve().parents[2]
        / "src"
        / "taskq"
        / "web"
        / "templates"
        / "_partials"
        / "job_card.html"
    ).read_text()
    assert "{% macro time_ago(ts) %}" not in source


def test_dead_sse_console_partial_is_deleted() -> None:
    """The never-included SSE console partial is gone; nothing
    extends or includes it."""
    from pathlib import Path

    partial = (
        Path(__file__).resolve().parents[2]
        / "src"
        / "taskq"
        / "web"
        / "templates"
        / "_partials"
        / "sse_console.html"
    )
    assert not partial.exists(), (
        "the dead sse_console partial must be deleted (it was never "
        "included by any page and advertised a console that cannot work)"
    )
    templates_root = Path(__file__).resolve().parents[2] / "src" / "taskq" / "web" / "templates"
    for path in templates_root.rglob("*.html"):
        if path.name == "sse_console.html":
            continue
        assert "sse_console" not in path.read_text(), (
            f"{path.name} still references the deleted partial"
        )
