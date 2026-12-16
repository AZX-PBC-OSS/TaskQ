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

import json
import os
import shutil
import subprocess
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

import pytest

from . import ServedPage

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
let pollResolvers = [];
let pollRejectors = [];

function makeContainer(total, capped) {
    const totalStr = total === null || total === undefined ? null : String(total);
    const cappedStr = capped === undefined || capped === null ? null : (capped ? "true" : "false");
    return {
        id: "job-table-container",
        tabIndex: -1,
        _outerHTML: "",
        get outerHTML() { return this._outerHTML; },
        set outerHTML(html) {
            this._outerHTML = html;
            // Assigning outerHTML replaces a connected element in the DOM.
            if (currentTableContainer === this) {
                const match = html.match(/data-total="(\d+)"/);
                log.push("table-replaced:" + (match ? match[1] : "missing"));
                const cappedMatch = html.match(/data-total-capped="([^"]*)"/);
                currentTableContainer = makeContainer(
                    match ? Number(match[1]) : null,
                    cappedMatch ? cappedMatch[1] === "true" : undefined
                );
            }
        },
        dataset: totalStr === null ? {} : { total: totalStr },
        getAttribute(name) {
            if (name === "data-total") return totalStr;
            if (name === "data-total-capped") return cappedStr;
            if (name === "tabindex") return "-1";
            return null;
        },
        focus() { log.push("focus:#job-table-container"); },
    };
}

let currentTableContainer = makeContainer(0);
let pendingHtmxTarget = null;
const filterForm = {
    id: "job-filters",
    tagName: "FORM",
    requestSubmit() { log.push("submit"); },
    querySelector() { return null; },
    closest() { return null; },
};

const statusIsland = { textContent: JSON.stringify({ chip: {}, text: {}, badgeBase: "" }) };

global.window = {
    htmx: {},
    location: {
        assign(url) { log.push("navigate:" + url); },
        reload() { log.push("reload"); },
    },
};
// The page's config island, seeded from the same 14 fields jobs.html
// renders - the components' only configuration source.
const jobConfig = {
    tab: "live", basePath: "/admin", pollIntervalMs: 1000,
    sort: "", order: "desc",
    cursorAt: null, cursorId: null, cursorDir: null, liveOn: true,
    selectedStatuses: [], allStatuses: [], totalRows: 0, totalCount: 0,
};
const jobConfigIsland = { textContent: "" };
global.document = {
    addEventListener(name, fn) { listeners[name] = fn; },
    dispatchEvent(event) {
        if (listeners[event.type]) listeners[event.type](event);
        return true;
    },
    body: {
        addEventListener(name, fn) { listeners[name] = fn; },
        removeEventListener(name, fn) { if (listeners[name] === fn) delete listeners[name]; },
    },
    getElementById(id) {
        if (id === "job-table-container") return currentTableContainer;
        if (id === "taskq-status-classes") return statusIsland;
        if (id === "taskq-job-config") return jobConfigIsland;
        if (id === "job-filters") return filterForm;
        // /jobs renders no shared status island; a page element that is not
        // scripted here is absent, exactly as admin.js's own lookups expect.
        return null;
    },
    querySelector(selector) {
        if (selector === "#job-table-container tbody") {
            return { querySelectorAll() { return [{}]; } };
        }
        return null;
    },
    createElement() {
        return {
            innerHTML: "",
            querySelector(selector) {
                if (selector === "#job-table-container" && (
                    scenario === "focus-on-user-swaps-not-live-poll"
                    || scenario === "stale-poll-after-user-swap"
                    || scenario === "out-of-order-table-polls"
                    || scenario === "stale-poll-network-error"
                    || scenario === "live-poll-refusal-recovery"
                    || scenario === "live-poll-client-timeout-recovery"
                    || scenario === "poll-to-empty-container"
                    || scenario === "poll-from-capped-to-exact"
                )) {
                    const match = this.innerHTML.match(/data-total="(\d+)"/);
                    const cappedMatch = this.innerHTML.match(/data-total-capped="([^"]*)"/);
                    const parsed = makeContainer(
                        match ? Number(match[1]) : null,
                        cappedMatch ? cappedMatch[1] === "true" : undefined
                    );
                    parsed._outerHTML = this.innerHTML;
                    return parsed;
                }
                return null;
            },
        };
    },
};
global.Alpine = { data(name, factory) { components[name] = factory; } };
global.CustomEvent = class { constructor(type) { this.type = type; } };
// The stub form's fields: what the browser would submit from #job-filters.
// FormData yields them verbatim and the table poll sends them as-is - the
// /jobs route declares the table-only live toggle too.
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
global.setInterval = (fn, ms) => { const id = nextTimer++; timers.push({ id, fn, ms, due: now + ms, repeat: true }); return id; };
global.clearInterval = (id) => { timers = timers.filter((t) => t.id !== id); };
global.setTimeout = (fn, ms) => { const id = nextTimer++; timers.push({ id, fn, ms, due: now + ms, repeat: false }); return id; };
global.clearTimeout = (id) => { timers = timers.filter((t) => t.id !== id); };
global.fetch = (url, opts) => {
    log.push("fetch:" + url.split("?")[0]);
    log.push("qs:" + (url.split("?")[1] || ""));
    if (scenario.indexOf("live-poll-401") === 0) {
        // The server refuses the poll before authentication; HX-Redirect is
        // the full-page sign-in URL, when it sends one at all.
        const redirectTarget = {
            "live-poll-401-same-origin-redirect": "/login?next=%2Fadmin%2Fjobs",
            "live-poll-401-cross-origin-redirect": "https://idp.example/login",
            "live-poll-401-protocol-relative-redirect": "//idp.example/login",
            "live-poll-401-backslash-redirect": "/\\idp.example/login",
        }[scenario] || null;
        return Promise.resolve({
            status: 401,
            headers: { get(name) { return name.toLowerCase() === "hx-redirect" ? redirectTarget : null; } },
            text: () => Promise.resolve(""),
        });
    }
    if (scenario === "live-poll-403-refusal") {
        return Promise.resolve({
            status: 403,
            headers: { get() { return null; } },
            text: () => Promise.resolve("<html><body>Access denied</body></html>"),
        });
    }
    if (scenario === "live-poll-503-timeout") {
        // The admin error boundary answers a timed-out poll with its 503 page,
        // which carries no table for the poll to swap in.
        return Promise.resolve({
            status: 503,
            headers: { get() { return null; } },
            text: () => Promise.resolve("<html><body>The database query timed out</body></html>"),
        });
    }
    if (scenario === "live-poll-500-failure") {
        return Promise.resolve({
            status: 500,
            headers: { get() { return null; } },
            text: () => Promise.resolve("<html><body>Internal Server Error</body></html>"),
        });
    }
    if (scenario === "live-poll-network-failure") {
        // The request never reaches the server at all (a dropped connection,
        // a proxy refusing it): there is no response to read a status from.
        return Promise.reject(new Error("network down"));
    }
    if (scenario === "live-poll-client-timeout" || scenario === "live-poll-client-timeout-recovery") {
        const fetchCount = log.filter((entry) => entry === "fetch:/admin/jobs").length;
        if (fetchCount === 1) {
            return new Promise((_resolve, reject) => {
                if (opts && opts.signal) {
                    opts.signal.addEventListener("abort", () => {
                        log.push("fetch-aborted");
                        const err = new Error("aborted");
                        err.name = "AbortError";
                        reject(err);
                    });
                }
            });
        }
        return Promise.resolve({
            status: 200,
            headers: { get() { return null; } },
            text: () => Promise.resolve('<div id="job-table-container" tabindex="-1" data-total="9"></div>'),
        });
    }
    if (scenario === "poll-to-empty-container" || scenario === "poll-from-capped-to-exact") {
        const total = scenario === "poll-to-empty-container" ? 0 : 37;
        return Promise.resolve({
            status: 200,
            headers: { get() { return null; } },
            text: () => Promise.resolve(
                `<div id="job-table-container" tabindex="-1" data-total="${total}" data-total-capped="false"></div>`
            ),
        });
    }
    if (scenario === "live-poll-refusal-recovery") {
        const fetchCount = log.filter((entry) => entry === "fetch:/admin/jobs").length;
        if (fetchCount === 1) {
            return Promise.resolve({
                status: 403,
                headers: { get() { return null; } },
                text: () => Promise.resolve("<html><body>Access denied</body></html>"),
            });
        }
        return Promise.resolve({
            status: 200,
            headers: { get() { return null; } },
            text: () => Promise.resolve('<div id="job-table-container" tabindex="-1" data-total="5"></div>'),
        });
    }
    if (scenario === "focus-on-user-swaps-not-live-poll") {
        return Promise.resolve({
            text: () => Promise.resolve('<div id="job-table-container" tabindex="-1" data-total="3"></div>'),
        });
    }
    if (
        scenario === "stale-poll-after-user-swap"
        || scenario === "out-of-order-table-polls"
        || scenario === "stale-poll-network-error"
        || scenario === "stale-live-poll-401"
    ) {
        const responseTotal = (
            (scenario === "out-of-order-table-polls" || scenario === "stale-poll-network-error")
            && pollResolvers.length === 1
        ) ? 7 : 3;
        return new Promise((resolve, reject) => {
            pollResolvers.push(() => resolve({
                status: scenario === "stale-live-poll-401" ? 401 : 200,
                headers: { get(name) {
                    return scenario === "stale-live-poll-401" && name.toLowerCase() === "hx-redirect"
                        ? "/login?next=%2Fadmin%2Fjobs"
                        : null;
                } },
                text: () => Promise.resolve(`<div id="job-table-container" tabindex="-1" data-total="${responseTotal}"></div>`),
            }));
            pollRejectors.push((err) => reject(err));
        });
    }
    return { then() { return { then() { return { catch() {} }; } }; } };
};

// What htmx fires before issuing a request: the path is what the anchor or
// form declared (pagination links carry their cursor in the query string,
// form submits never do). Emits only if the component registered a listener.
function htmxRequest(params, elt) {
    const qs = new URLSearchParams(params).toString();
    const fn = listeners["htmx:beforeRequest"];
    const trigger = elt || filterForm;
    // htmx resolves and captures the swap target before issuing the request.
    pendingHtmxTarget = currentTableContainer;
    if (fn) fn({ target: trigger, detail: { elt: trigger, target: pendingHtmxTarget, requestConfig: { path: "/admin/jobs" + (qs ? "?" + qs : ""), elt: trigger, target: pendingHtmxTarget } } });
}

function htmxTableSwap(newTotal, triggerElt, capped) {
    const oldTarget = pendingHtmxTarget || currentTableContainer;
    const newTarget = newTotal === undefined ? oldTarget : makeContainer(newTotal, capped);
    if (oldTarget === currentTableContainer) currentTableContainer = newTarget;
    pendingHtmxTarget = null;
    const fn = listeners["htmx:afterSwap"];
    // A swap into a detached target does not bubble to the body listener.
    if (fn && newTarget === currentTableContainer) {
        fn({
            target: newTarget,
            detail: { target: oldTarget, elt: triggerElt || filterForm },
        });
    }
}

function htmxAfterRequest() {
    const target = pendingHtmxTarget || currentTableContainer;
    pendingHtmxTarget = null;
    const fn = listeners["htmx:afterRequest"];
    if (fn) fn({ detail: { target: target, requestConfig: { target: target } } });
}

function makeTableLink(kind) {
    return {
        tagName: "A",
        getAttribute(name) { return name === "data-nav-kind" ? kind : null; },
        closest(selector) { return selector === "#job-table-container" ? currentTableContainer : null; },
    };
}

function advance(ms) {
    const target = now + ms;
    while (true) {
        const due = timers.filter((t) => t.due <= target).sort((a, b) => a.due - b.due)[0];
        if (!due) break;
        now = due.due;
        if (due.repeat) {
            due.due += due.ms;
        } else {
            timers = timers.filter((t) => t.id !== due.id);
        }
        due.fn();
    }
    now = target;
}

if (scenario === "starts-paused") jobConfig.liveOn = false;
if (scenario === "poll-preserves-deep-linked-sort") {
    jobConfig.sort = "started_at";
    jobConfig.order = "asc";
}
if (scenario === "poll-preserves-deep-linked-cursor") {
    jobConfig.cursorAt = "";
    jobConfig.cursorId = "0198e2a7-9c1b-7c6a-b2f5-3f4a5b6c7d8e";
    jobConfig.cursorDir = "prev";
    jobConfig.sort = "started_at";
    jobConfig.order = "desc";
}
if (scenario === "failed-navigation-keeps-current-page") {
    jobConfig.cursorAt = "2026-09-16T11:00:00";
    jobConfig.cursorId = "0198e2a7-9c1b-7c6a-b2f5-3f4a5b6c7d8e";
    jobConfig.cursorDir = "prev";
    jobConfig.sort = "started_at";
    jobConfig.order = "asc";
}
if (
    scenario === "archived-htmx-swap"
    || scenario === "swap-coherent-count-with-unsubmitted-edit"
    || scenario === "switch-archived-to-live"
    || scenario === "switch-archived-to-live-while-paused"
) {
    jobConfig.tab = "archived";
}
if (scenario === "switch-archived-to-live-while-paused") {
    jobConfig.liveOn = false;
}
if (scenario === "capped-total-boot" || scenario === "swap-from-capped-to-uncapped") {
    // The server stopped counting at its cap: the island says the total is a
    // floor rather than the figure it would have been.
    jobConfig.totalRows = 1;
    jobConfig.totalCount = 1000;
    jobConfig.totalCountCapped = true;
}
if (scenario === "capped-total-non-1000") {
    // A different cap supplied by the server must drive totalDisplay directly.
    jobConfig.totalRows = 1;
    jobConfig.totalCount = 250;
    jobConfig.totalCountCapped = true;
}
if (scenario === "exact-total-boot") {
    jobConfig.totalRows = 1;
    jobConfig.totalCount = 1000;
}
if (scenario === "poll-to-empty-container" || scenario === "poll-from-capped-to-exact") {
    jobConfig.totalRows = 1;
    jobConfig.totalCount = 1000;
    jobConfig.totalCountCapped = true;
}
jobConfigIsland.textContent = JSON.stringify(jobConfig);
new Function(src)();
listeners["alpine:init"]();
const page = components.jobsPage();
page.init();

if (scenario === "poll-while-sse-connected") {
    advance(3000);
} else if (scenario === "capped-total-boot" || scenario === "capped-total-non-1000") {
    // The boot state is the report: nothing to drive.
} else if (scenario === "swap-from-capped-to-uncapped") {
    htmxTableSwap(37);
} else if (scenario === "swap-from-uncapped-to-capped") {
    htmxTableSwap(1000, undefined, true);
} else if (scenario === "poll-to-empty-container" || scenario === "poll-from-capped-to-exact") {
    page.refreshTable();
} else if (scenario === "live-poll-503-timeout" || scenario === "live-poll-500-failure"
    || scenario === "live-poll-network-failure") {
    page.refreshTable();
} else if (scenario === "poll-preserves-cursor") {
    htmxRequest({ cursor_at: "2026-09-16T12:00:00", cursor_id: "j9", cursor_dir: "next" });
    htmxTableSwap(3);
    // htmx fires afterRequest after a successful swap's afterSwap: the
    // committed page must survive the end-of-request cleanup.
    htmxAfterRequest();
    advance(3000);
} else if (scenario === "poll-preserves-null-cursor") {
    htmxRequest({ cursor_at: "", cursor_id: "0198e2a7-9c1b-7c6a-b2f5-3f4a5b6c7d8e", cursor_dir: "next", sort: "started_at", order: "desc" });
    htmxTableSwap(3);
    advance(3000);
} else if (scenario === "poll-preserves-deep-linked-sort") {
    advance(3000);
} else if (scenario === "poll-preserves-deep-linked-cursor") {
    advance(3000);
} else if (scenario === "filter-submit-repages") {
    htmxRequest({ cursor_at: "2026-09-16T12:00:00", cursor_id: "j9", cursor_dir: "next" });
    htmxTableSwap(3);
    htmxRequest({});
    htmxTableSwap(3);
    advance(3000);
} else if (scenario === "sse-forward-on-cursor-page") {
    htmxRequest({ cursor_at: "2026-09-16T12:00:00", cursor_id: "j9", cursor_dir: "next" });
    htmxTableSwap(3);
    global.lastEventSource.emit("state_change", { type: "cancel", job_id: "j1", worker_id: "w1" });
} else if (scenario === "sse-payload-without-status") {
    global.lastEventSource.emit("state_change", { type: "cancel", job_id: "j1", worker_id: "w1" });
} else if (scenario === "sse-terminal-status-for-unlisted-row") {
    global.lastEventSource.emit("state_change", { job_id: "j1", status: "succeeded" });
} else if (scenario === "sse-error-keeps-polling") {
    global.lastEventSource.handlers["error"]();
    advance(2000);
} else if (scenario === "sse-malformed-frame-keeps-polling") {
    global.lastEventSource.handlers["state_change"]({ data: "{not-json" });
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
} else if (scenario === "archived-htmx-swap") {
    htmxTableSwap(14);
} else if (scenario === "swap-coherent-count-with-unsubmitted-edit") {
    // Operator typed a new error_class without submitting, then clicked Next
    // and then a sort header. Both server fragments describe the previously
    // submitted filter set via data-total.
    FORM_FIELDS.find(([name]) => name === "error_class")[1] = "TimeoutError";
    const nextLink = makeTableLink("pagination");
    htmxRequest({ tab: "archived", error_class: "ValueError", cursor_at: "2026-09-16T12:00:00", cursor_id: "j9", cursor_dir: "next" }, nextLink);
    htmxTableSwap(7, nextLink);
    log.push("after-next-total:" + page.totalCount);
    const sortLink = makeTableLink("sort");
    htmxRequest({ tab: "archived", error_class: "ValueError", sort: "actor", order: "asc" }, sortLink);
    htmxTableSwap(12, sortLink);
    log.push("after-sort-total:" + page.totalCount);
} else if (scenario === "switch-archived-to-live") {
    page.switchTab("live");
    advance(2000);
} else if (scenario === "switch-live-to-archived") {
    page.switchTab("archived");
    advance(3000);
} else if (scenario === "switch-archived-to-live-while-paused") {
    page.switchTab("live");
    advance(3000);
} else if (scenario === "focus-on-user-swaps-not-live-poll") {
    const nextLink = makeTableLink("pagination");
    htmxRequest({ cursor_at: "2026-09-16T12:00:00", cursor_id: "j9", cursor_dir: "next" }, nextLink);
    htmxTableSwap(10, nextLink);
    log.push("marker:after-next");
    const sortLink = makeTableLink("sort");
    htmxRequest({ sort: "actor", order: "asc" }, sortLink);
    htmxTableSwap(10, sortLink);
    log.push("marker:after-sort");
    log.push("announcement:" + page.statusAnnouncement);
    advance(1000);
} else if (scenario === "stale-poll-after-user-swap") {
    // The poll captured the current container before this user navigation.
    // The HTMX swap installs a newer fragment first; only then does the old
    // poll's response arrive.
    page.refreshTable();
    const nextLink = makeTableLink("pagination");
    htmxRequest({ cursor_at: "2026-09-16T12:00:00", cursor_id: "j9", cursor_dir: "next" }, nextLink);
    htmxTableSwap(7, nextLink);
    log.push("after-user-swap-total:" + page.totalCount);
    pollResolvers[0]();
} else if (scenario === "poll-during-user-request") {
    const nextLink = makeTableLink("pagination");
    htmxRequest({ cursor_at: "2026-09-16T12:00:00", cursor_id: "j9", cursor_dir: "next" }, nextLink);
    // The refresh is requested while the operator's request is pending;
    // production defers it rather than starting against HTMX's target.
    page.refreshTable();
    htmxTableSwap(7, nextLink);
} else if (scenario === "poll-before-user-swap") {
    const nextLink = makeTableLink("pagination");
    htmxRequest({ cursor_at: "2026-09-16T12:00:00", cursor_id: "j9", cursor_dir: "next" }, nextLink);
    // Before the fix this poll answered FIRST and detached HTMX's captured
    // target. The fixed component defers the read until the swap has landed.
    page.refreshTable();
    setImmediate(() => {
        htmxTableSwap(7, nextLink);
        log.push("domTotal:" + currentTableContainer.getAttribute("data-total"));
    });
} else if (scenario === "failed-navigation-releases-poll") {
    const nextLink = makeTableLink("pagination");
    htmxRequest({ cursor_at: "2026-09-16T12:00:00", cursor_id: "j9", cursor_dir: "next" }, nextLink);
    htmxAfterRequest();
    advance(1000);
} else if (scenario === "failed-navigation-keeps-current-page") {
    const nextLink = makeTableLink("pagination");
    htmxRequest({ cursor_at: "2026-09-16T12:00:00", cursor_id: "j9", cursor_dir: "next", sort: "actor", order: "desc" }, nextLink);
    // No afterSwap: the request failed, so the current page stays visible.
    htmxAfterRequest();
    advance(1000);
} else if (scenario === "out-of-order-table-polls") {
    page.refreshTable();
    page.refreshTable();
    // The second request answers first; the first request's older fragment
    // arrives afterwards and must be discarded.
    pollResolvers[1]();
    pollResolvers[0]();
} else if (scenario === "stale-poll-network-error") {
    page.refreshTable();
    page.refreshTable();
    // The second poll lands a fresh fragment; the older poll then rejects
    // with a network error and must not raise a stale-data alert.
    pollResolvers[1]();
    setImmediate(() => {
        pollRejectors[0](new Error("network down"));
        setImmediate(() => setImmediate(finish));
    });
} else if (scenario === "live-poll-client-timeout") {
    page.stopPolling();
    page.refreshTable();
    advance(15000);
} else if (scenario === "live-poll-client-timeout-recovery") {
    page.stopPolling();
    page.refreshTable();
    advance(15000);
    setImmediate(() => {
        log.push("after-timeout-pollError:" + page.pollError);
        page.refreshTable();
        setImmediate(() => setImmediate(finish));
    });
} else if (scenario === "stale-live-poll-401") {
    page.refreshTable();
    const nextLink = makeTableLink("pagination");
    htmxRequest({ cursor_at: "2026-09-16T12:00:00", cursor_id: "j9", cursor_dir: "next" }, nextLink);
    htmxTableSwap(7, nextLink);
    // The operator's newer navigation has already landed when the older
    // poll's refusal arrives.
    pollResolvers[0]();
} else if (scenario.indexOf("live-poll-401") === 0 || scenario === "live-poll-403-refusal") {
    page.refreshTable();
} else if (scenario === "live-poll-refusal-recovery") {
    page.refreshTable();
    setImmediate(() => {
        log.push("after-refusal-pollError:" + page.pollError);
        page.refreshTable();
        setImmediate(() => setImmediate(finish));
    });
} else if (scenario === "live-poll-reload-action") {
    page.reloadPage();
}
function finish() {
    log.push("pageRows:" + page.pageRows);
    log.push("totalCount:" + page.totalCount);
    log.push("totalCapped:" + page.totalCountCapped);
    log.push("rangeText:" + page.rangeText);
    log.push("announcement:" + page.statusAnnouncement);
    log.push("pollError:" + page.pollError);
    log.push("polling:" + (page.pollTimer !== null) + " sse:" + (page.eventSource !== null));
    process.stdout.write(JSON.stringify(log));
}

if (
    scenario === "live-poll-refusal-recovery"
    || scenario === "stale-poll-network-error"
    || scenario === "live-poll-client-timeout-recovery"
) {
    // finish() is scheduled after the staged promises settle above.
} else if (
    scenario === "focus-on-user-swaps-not-live-poll"
    || scenario === "stale-poll-after-user-swap"
    || scenario === "poll-during-user-request"
    || scenario === "poll-before-user-swap"
    || scenario === "out-of-order-table-polls"
    || scenario === "stale-live-poll-401"
    || scenario === "live-poll-403-refusal"
    || scenario === "poll-to-empty-container"
    || scenario === "poll-from-capped-to-exact"
    || scenario === "live-poll-503-timeout"
    || scenario === "live-poll-500-failure"
    || scenario === "live-poll-network-failure"
    || scenario === "live-poll-client-timeout"
    || scenario.indexOf("live-poll-401") === 0
) {
    setImmediate(() => setImmediate(finish));
} else {
    finish();
}
"""


def _drive(scenario: str, *, locale: str | None = None) -> list[str]:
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
        env=(dict(os.environ, LANG=locale, LC_ALL=locale) if locale is not None else None),
    )
    if result.returncode != 0:
        # Surface the child's stderr: a harness crash (a stub drift, a
        # scenario typo) must name the JS error, not exit status 1.
        pytest.fail(
            f"the harness Node process exited {result.returncode} "
            f"(its stderr follows)\n{result.stderr}"
        )
    return json.loads(result.stdout)


@requires_node
def test_htmx_table_swap_refreshes_the_archived_count_and_page_rows() -> None:
    """Archived has no poll to repair a stale header after an HTMX filter
    submit: the swap itself must refresh the page's row count, the header's
    total (from the swapped fragment's data-total), and the polite
    announcement - with no /jobs/count request at all."""
    log = _drive("archived-htmx-swap")
    assert "fetch:/admin/jobs/count" not in log, log
    assert "pageRows:1" in log, log
    assert "totalCount:14" in log, log
    assert "announcement:Showing 1\u20131 of 14 results" in log, log


# ── The filtered total's cap ───────────────────────────────────────────
#
# Above its cap the server reports a floor, and the component has to say so
# wherever it repeats the number: the visible range and the polite
# announcement both spell "1,000+" while the total is capped, and an exact
# count once a swap or poll installs one.


@requires_node
def test_a_capped_total_seeds_the_header_as_a_lower_bound() -> None:
    """The boot state comes from the island, and both views of the number - the
    visible range and the polite announcement - state the cap, so the no-JS
    render and the component's first paint agree."""
    log = _drive("capped-total-boot")

    assert "totalCapped:true" in log, log
    assert "rangeText:1\u20131 of 1,000+" in log, log
    assert "announcement:Showing 1\u20131 of 1,000+ results" in log, log


@requires_node
def test_a_capped_total_derives_its_floor_from_the_supplied_count() -> None:
    """``totalDisplay`` formats the server-supplied ``totalCount`` with a ``+``
    suffix rather than hardcoding ``1,000+``, so server cap changes stay in sync."""
    log = _drive("capped-total-non-1000")

    assert "totalCapped:true" in log, log
    assert "rangeText:1\u20131 of 250+" in log, log
    assert "announcement:Showing 1\u20131 of 250+ results" in log, log


@requires_node
def test_an_empty_total_seeds_zero_without_a_phantom_range() -> None:
    """The empty page boots to the same zero its server render displays."""
    log = _drive("empty-total-boot")

    assert "rangeText:0" in log, log
    assert "announcement:Showing 0 results" in log, log


@requires_node
def test_an_exact_total_boot_matches_the_servers_number_format() -> None:
    """A browser locale cannot make Alpine rewrite the server's exact total."""
    log = _drive("exact-total-boot", locale="de_DE.UTF-8")

    assert "rangeText:1\u20131 of 1,000" in log, log
    assert "announcement:Showing 1\u20131 of 1,000 results" in log, log


@requires_node
def test_a_swap_to_an_exact_total_replaces_the_lower_bound() -> None:
    """A fragment whose total is exact clears the cap: the header stops saying
    "1,000+" once the server has actually counted the set."""
    log = _drive("swap-from-capped-to-uncapped")

    assert "totalCapped:false" in log, log
    assert "rangeText:1\u20131 of 37" in log, log
    assert "announcement:Showing 1\u20131 of 37 results" in log, log


@requires_node
def test_a_swap_to_a_capped_total_renders_the_lower_bound() -> None:
    """And a fragment that hit the cap turns the exact figure back into a
    floor, so a growing result set never reads as a precise count."""
    log = _drive("swap-from-uncapped-to-capped")

    assert "totalCapped:true" in log, log
    assert "rangeText:1\u20131 of 1,000+" in log, log
    assert "announcement:Showing 1\u20131 of 1,000+ results" in log, log


@requires_node
def test_a_poll_that_empties_the_table_clears_the_total_and_the_cap() -> None:
    """An empty fragment after the filtered set drains is an exact zero,
    not a stale cap: the header must fall back to "0"."""
    log = _drive("poll-to-empty-container")

    assert "table-replaced:0" in log, log
    assert "totalCount:0" in log, log
    assert "totalCapped:false" in log, log
    assert "rangeText:0" in log, log
    assert "announcement:Showing 1\u20131 of 1,000+ results" in log, log


@requires_node
def test_a_poll_to_an_exact_total_replaces_the_lower_bound() -> None:
    """A background poll can shrink a capped set to an exact nonzero total."""
    log = _drive("poll-from-capped-to-exact")

    assert "table-replaced:37" in log, log
    assert "totalCount:37" in log, log
    assert "totalCapped:false" in log, log
    assert "rangeText:1\u20131 of 37" in log, log
    # Background refreshes deliberately leave the polite region untouched.
    assert "announcement:Showing 1\u20131 of 1,000+ results" in log, log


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


def _job_config(html: str) -> dict[str, Any]:
    """The jobs page's inert config island, parsed as the browser does."""
    page = ServedPage()
    page.feed(html)
    page.close()
    return json.loads(page.island("taskq-job-config"))


def test_jobs_page_supplies_the_deep_linked_sort_to_live_refresh(
    make_app: Callable[..., Any],
) -> None:
    """The served page, not only the Node fixture, seeds the ordering that
    refreshTable puts back into every poll."""
    response = make_app().get("/jobs", params={"sort": "started_at", "order": "asc"})

    assert response.status_code == 200
    config = _job_config(response.text)
    assert config["sort"] == "started_at"
    assert config["order"] == "asc"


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
    config = _job_config(response.text)
    assert config["cursorAt"] == ""
    assert config["cursorId"] == "0198e2a7-9c1b-7c6a-b2f5-3f4a5b6c7d8e"
    assert config["cursorDir"] == "prev"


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
def test_malformed_sse_frame_does_not_stop_live_polling() -> None:
    """A malformed frame costs that push alone: its parse failure must not
    close the stream, trigger a misleading refresh, or stop the next polls."""
    log = _drive("sse-malformed-frame-keeps-polling")
    assert "sse-close" not in log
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


@requires_node
def test_pagination_and_sort_swaps_use_fragment_total_instead_of_unsubmitted_form_edit() -> None:
    """When an operator edits a filter without submitting and then clicks Next
    or a sort header, the swapped fragment's rows come from the last submitted
    filter. The header total must come from that swapped fragment's data-total
    with zero redundant /jobs/count requests rather than re-reading the
    unsubmitted form edit."""
    log = _drive("swap-coherent-count-with-unsubmitted-edit")
    assert "after-next-total:7" in log, log
    assert "after-sort-total:12" in log, log
    assert "fetch:/admin/jobs/count" not in log, log


@requires_node
def test_switching_from_archived_to_live_starts_polling_and_sse() -> None:
    """Opening on Archived and switching to Live must start both the poll
    timer and SSE stream when liveOn is enabled."""
    log = _drive("switch-archived-to-live")
    assert "sse-open:/admin/sse/jobs" in log, log
    assert log.count("fetch:/admin/jobs") == 2, log
    assert log[-1] == "polling:true sse:true", log


@requires_node
def test_switching_from_live_to_archived_stops_polling_and_sse() -> None:
    """Opening on Live and switching to Archived must tear down both SSE and
    polling so the archive view is never polled in the background."""
    log = _drive("switch-live-to-archived")
    assert "sse-close" in log, log
    assert log.count("fetch:/admin/jobs") == 0, log
    assert log[-1] == "polling:false sse:false", log


@requires_node
def test_switching_from_archived_to_live_preserves_paused_state() -> None:
    """If the operator opened paused (liveOn=false) on Archived and switched
    to Live, live transport stays stopped until they explicitly resume."""
    log = _drive("switch-archived-to-live-while-paused")
    assert "sse-open:/admin/sse/jobs" not in log, log
    assert log.count("fetch:/admin/jobs") == 0, log
    assert log[-1] == "polling:false sse:false", log


@requires_node
def test_a_poll_started_before_a_user_swap_cannot_restore_the_older_total() -> None:
    """A poll captures the table container when its fetch starts. If an HTMX
    pagination swap installs a newer fragment first, the old container is
    detached: its late response must not copy the older filtered total onto
    the header beside the newer page's rows."""
    log = _drive("stale-poll-after-user-swap")
    assert "after-user-swap-total:7" in log, log
    assert "totalCount:7" in log, log
    assert "announcement:Showing 1\u20131 of 7 results" in log, log


@requires_node
def test_a_poll_requested_during_user_navigation_waits_for_the_landed_swap() -> None:
    """A timer/SSE refresh requested while HTMX navigation is pending must
    not start against the target HTMX already captured. The operator's
    fragment lands coherently, with no competing poll request at all."""
    log = _drive("poll-during-user-request")
    assert "fetch:/admin/jobs" not in log, log
    assert "totalCount:7" in log, log
    assert "announcement:Showing 1\u20131 of 7 results" in log, log


@requires_node
def test_a_poll_landing_first_cannot_detach_the_pending_user_swap_target() -> None:
    """HTMX captures its swap target when navigation starts. A poll that
    answers while that navigation is pending must not replace the target:
    the user's later fragment would otherwise swap into a detached tree,
    leaving the older poll rows and total visible beside the pushed URL."""
    log = _drive("poll-before-user-swap")
    assert "fetch:/admin/jobs" not in log, log
    assert "domTotal:7" in log, log
    assert "totalCount:7" in log, log


@requires_node
def test_a_failed_user_navigation_releases_the_poll_exclusion() -> None:
    """A refused or failed HTMX navigation has no table swap. Its completion
    must release the poll exclusion so live refresh resumes on the next tick."""
    log = _drive("failed-navigation-releases-poll")
    assert "fetch:/admin/jobs" in log, log


@requires_node
def test_a_failed_navigation_keeps_the_current_page_for_the_next_poll() -> None:
    """A failed pagination request never swaps the table or pushes its URL.

    Live refresh must therefore keep the cursor and ordering of the page still
    on screen, rather than letting the failed request's target take effect on
    the next timer tick.
    """
    log = _drive("failed-navigation-keeps-current-page")

    table_queries = [parse_qs(entry[3:]) for entry in log if entry.startswith("qs:")]
    assert len(table_queries) == 1, log
    query = table_queries[0]
    assert query["cursor_at"] == ["2026-09-16T11:00:00"], log
    assert query["cursor_id"] == ["0198e2a7-9c1b-7c6a-b2f5-3f4a5b6c7d8e"], log
    assert query["cursor_dir"] == ["prev"], log
    assert query["sort"] == ["started_at"], log
    assert query["order"] == ["asc"], log


@requires_node
def test_an_older_poll_response_cannot_overwrite_a_newer_poll_total() -> None:
    """Two live reads can overlap when a database response crosses a timer
    tick. The newest request's fragment is the only one allowed to publish
    its filtered total."""
    log = _drive("out-of-order-table-polls")
    assert "totalCount:7" in log, log


# ── A live poll refused before authentication ──────────────────────────
#
# The poll runs on a timer with no operator watching it, so a refused poll
# cannot show its own error: it either takes the whole page to the host's
# sign-in route, or leaves the visible table exactly as it was.


@requires_node
def test_a_stale_refused_poll_cannot_navigate_after_a_newer_table_swap() -> None:
    """Latest-request-wins covers authentication too: an old 401 arriving after
    the operator's newer navigation must not send the settled page to login or
    raise a stale refusal banner."""
    log = _drive("stale-live-poll-401")

    assert not [entry for entry in log if entry.startswith("navigate:")], log
    assert "pollError:" in log, log
    assert "totalCount:7" in log, log


@requires_node
def test_a_refused_live_poll_navigates_to_the_sign_in_page() -> None:
    """The server's ``HX-Redirect`` is a full-page sign-in hand-off, not a
    fragment: swapping a login page into #job-table-container would leave the
    operator with an error banner and no way to authenticate."""
    log = _drive("live-poll-401-same-origin-redirect")

    assert "navigate:/login?next=%2Fadmin%2Fjobs" in log, log
    assert not [entry for entry in log if entry.startswith("table-replaced:")], log
    assert "pollError:" in log, log


@pytest.mark.parametrize(
    "scenario",
    [
        "live-poll-401-cross-origin-redirect",
        "live-poll-401-protocol-relative-redirect",
        "live-poll-401-backslash-redirect",
    ],
)
@requires_node
def test_a_refused_live_poll_ignores_a_redirect_off_this_origin(scenario: str) -> None:
    """Only a same-origin path without backslashes is followed: an absolute,
    protocol-relative, or backslash value is rejected and surfaced as a 401
    refusal notice rather than navigating off-origin."""
    log = _drive(scenario)

    assert not [entry for entry in log if entry.startswith("navigate:")], log
    assert not [entry for entry in log if entry.startswith("table-replaced:")], log
    poll_errors = [entry for entry in log if entry.startswith("pollError:")]
    assert len(poll_errors) == 1 and "401" in poll_errors[0], log
    assert log[-1] == "polling:true sse:true", log


@requires_node
def test_a_refused_live_poll_without_a_sign_in_url_leaves_the_table_alone() -> None:
    """A mount whose host configured no login route leaves the visible table
    intact and surfaces a persistent 401 notice so stale rows never look live."""
    log = _drive("live-poll-401-without-redirect")

    assert not [entry for entry in log if entry.startswith("navigate:")], log
    assert not [entry for entry in log if entry.startswith("table-replaced:")], log
    poll_errors = [entry for entry in log if entry.startswith("pollError:")]
    assert len(poll_errors) == 1 and "401" in poll_errors[0], log


@requires_node
def test_a_403_live_poll_surfaces_an_access_denied_notice_without_touching_the_table() -> None:
    """A group-mismatch 403 keeps the table intact without navigating and
    surfaces a visible 403 refusal notice."""
    log = _drive("live-poll-403-refusal")

    assert not [entry for entry in log if entry.startswith("navigate:")], log
    assert not [entry for entry in log if entry.startswith("table-replaced:")], log
    poll_errors = [entry for entry in log if entry.startswith("pollError:")]
    assert len(poll_errors) == 1 and "403" in poll_errors[0], log


@requires_node
def test_a_timed_out_live_poll_surfaces_a_visible_notice() -> None:
    """A poll that answers 503 carries the admin error page, which has no table
    to swap. Ignoring it would leave rows from before the outage on screen
    looking live, so the refusal notice names the failure instead."""
    log = _drive("live-poll-503-timeout")

    assert not [entry for entry in log if entry.startswith("table-replaced:")], log
    poll_errors = [entry for entry in log if entry.startswith("pollError:")]
    assert len(poll_errors) == 1 and "503" in poll_errors[0], log


@requires_node
def test_any_other_failed_live_poll_surfaces_its_status() -> None:
    """Every other non-OK answer is surfaced the same way: a background read
    that failed must never pass for a live table."""
    log = _drive("live-poll-500-failure")

    assert not [entry for entry in log if entry.startswith("table-replaced:")], log
    poll_errors = [entry for entry in log if entry.startswith("pollError:")]
    assert len(poll_errors) == 1 and "500" in poll_errors[0], log


@requires_node
def test_an_unreachable_live_poll_surfaces_a_visible_notice() -> None:
    """A poll that never reaches the server has no response to inspect, so its
    rejection carries the same notice: an unreachable admin must not leave old
    rows on screen looking live."""
    log = _drive("live-poll-network-failure")

    assert not [entry for entry in log if entry.startswith("table-replaced:")], log
    poll_errors = [entry for entry in log if entry.startswith("pollError:")]
    assert len(poll_errors) == 1 and "could not be reached" in poll_errors[0], log


@requires_node
def test_a_superseded_poll_network_failure_does_not_overwrite_a_newer_table_swap() -> None:
    """If an older poll fails after a newer poll has already swapped a fresh
    fragment into the table, the stale rejection must leave ``pollError`` empty
    and keep the newer fragment installed."""
    log = _drive("stale-poll-network-error")

    assert "table-replaced:7" in log, log
    assert "totalCount:7" in log, log
    assert "pollError:" in log, log


@requires_node
def test_a_stalled_live_poll_aborts_on_timeout_and_surfaces_a_visible_notice() -> None:
    """A live poll whose fetch hangs indefinitely aborts at the client timeout
    so a dead proxy or dropped VPN surfaces the stale-data alert."""
    log = _drive("live-poll-client-timeout")

    assert "fetch-aborted" in log, log
    assert not [entry for entry in log if entry.startswith("table-replaced:")], log
    poll_errors = [entry for entry in log if entry.startswith("pollError:")]
    assert len(poll_errors) == 1 and "timed out" in poll_errors[0], log


@requires_node
def test_a_client_timed_out_live_poll_recovers_on_the_next_refresh() -> None:
    """After a stalled poll aborts and raises ``pollError``, a subsequent
    healthy poll installs the fresh fragment and clears the alert."""
    log = _drive("live-poll-client-timeout-recovery")

    after_timeout = [entry for entry in log if entry.startswith("after-timeout-pollError:")]
    assert len(after_timeout) == 1 and "timed out" in after_timeout[0], log
    assert "table-replaced:9" in log, log
    assert "totalCount:9" in log, log
    assert "pollError:" in log, log


@requires_node
def test_a_poll_refusal_notice_clears_after_a_successful_refresh() -> None:
    """Once a subsequent live poll succeeds and swaps the table, the refusal
    notice clears so the operator sees live status again."""
    log = _drive("live-poll-refusal-recovery")

    after_refusal = [entry for entry in log if entry.startswith("after-refusal-pollError:")]
    assert len(after_refusal) == 1 and "403" in after_refusal[0], log
    assert "table-replaced:5" in log, log
    assert "totalCount:5" in log, log
    assert "pollError:" in log, log


@requires_node
def test_the_refusal_banner_reload_action_reloads_the_page() -> None:
    """Clicking the refusal banner's reload button delegates to ``location.reload``."""
    log = _drive("live-poll-reload-action")

    assert "reload" in log, log


def test_jobs_page_renders_an_accessible_live_poll_refusal_banner(
    make_app: Callable[..., Any],
) -> None:
    """``jobs.html`` renders a strict-CSP-safe ``role="alert"`` banner wired to
    ``jobsPage``'s refusal state and reload action."""
    response = make_app().get("/jobs")

    assert response.status_code == 200
    assert 'role="alert"' in response.text
    assert 'x-show="hasPollError"' in response.text
    assert 'x-text="pollError"' in response.text
    assert '@click="reloadPage"' in response.text


@requires_node
def test_user_pagination_and_sort_swaps_focus_table_container_while_live_poll_does_not() -> None:
    """User-initiated HTMX pagination and sort swaps move focus deliberately
    to the swapped #job-table-container so keyboard focus is not dropped to
    document.body; a background live refresh must never steal focus. The
    polite announcement follows the same split: it updates on the operator
    swaps and stays untouched by the background poll tick, even though that
    tick does move the header's total."""
    log = _drive("focus-on-user-swaps-not-live-poll")
    after_next = log.index("marker:after-next")
    after_sort = log.index("marker:after-sort")
    assert "focus:#job-table-container" in log[:after_next], log
    assert "focus:#job-table-container" in log[after_next:after_sort], log
    assert "fetch:/admin/jobs" in log[after_sort:], log
    assert "focus:#job-table-container" not in log[after_sort:], log
    # The announcement carried the swap's own range (pageRows 1, total 10)
    # both right after the sort swap and after the poll tick moved the
    # total to the fragment's 3: the poll updates the number, never the
    # announcement.
    announcements = [entry for entry in log[after_sort:] if entry.startswith("announcement:")]
    assert announcements == ["announcement:Showing 1\u20131 of 10 results"] * 2, log
    assert "totalCount:3" in log, log
