"use strict";

/*
 * Drives the real src/taskq/web/static/workflows.js under Node against a
 * jsdom window populated with the real server-rendered workflow_detail.html
 * template (passed on stdin as JSON by tests/web_admin/_fixtures.py), and
 * prints one JSON report of what the page script did.
 *
 * The assertions live in the Python modules that own the behaviours:
 * tests/web_admin/test_workflows_page.py (the run page's interactions) and
 * tests/web_admin/test_wf_hc_cures_pins.py (the live frame patch and the node
 * panel's render).
 *
 * Usage: node workflows_page_runtime.js < payload.json
 */

const fs = require("fs");
const path = require("path");
const { JSDOM } = require("jsdom");

const STATIC_JS = path.resolve(
    __dirname,
    "..",
    "..",
    "src",
    "taskq",
    "web",
    "static",
    "workflows.js"
);

const HOSTILE_MARKUP = "<img src=x onerror=alert(1)>";
const HOSTILE_SCRIPT = "<script>alert(1)</script>";
const WALK_NOTE =
    "the display shows the first 9000 characters of 42000 - 33000 not shown";
const MERMAID_MARKUP =
    '<svg data-renderer="mermaid">' +
    ["solo", "pruned", "done"]
        .map((key) => `<g id="flowchart-${key}-1" class="node"><polygon></polygon></g>`)
        .join("") +
    "</svg>";

const report = { errors: [] };

async function stage(name, fn) {
    try {
        return await fn();
    } catch (err) {
        // Reported, never swallowed: a stage that blew up is a finding, and the
        // Python side asserts this list is empty before anything else.
        report.errors.push({
            stage: name,
            name: err && err.name,
            message: err && err.message,
            stack: err && err.stack,
        });
        return null;
    }
}

function settle() {
    // Every async surface here is a promise chain (the mermaid render, the
    // fetches); draining the microtask queue is the whole wait. No timers, so
    // the harness is deterministic and never sleeps.
    return new Promise((resolve) => setImmediate(resolve));
}

async function settleAll() {
    for (let round = 0; round < 8; round += 1) await settle();
}

function snapshotNode(key, status, errorClass) {
    return {
        key,
        status,
        error_class: errorClass || null,
        hold: false,
        map_done: 0,
        map_children: 0,
        deferral_label: null,
        deadline_label: null,
        blocking_reason: null,
        wf_route: null,
        wf_skip: null,
        wf_exit: null,
        wf_loop_outcome: null,
    };
}

// ── the panel payloads the routes serve ─────────────────────────────────

function io(patch) {
    return Object.assign(
        {
            input: null,
            result: null,
            capture: null,
            capture_suppressed: false,
            capture_pruned: false,
        },
        patch || {}
    );
}

const PANEL_PAYLOADS = {
    solo: {
        key: "solo",
        map_index: null,
        status: "failed",
        attempt: 2,
        max_attempts: 3,
        retry_kind: "transient",
        trace_id: null,
        cache_hit: null,
        error_class: "EvilError",
        error_message: HOSTILE_MARKUP,
        parent: null,
        timeline: [],
        io: io({
            capture: { input: '{"doc":"d1"}', error: "the armed failure" },
            capture_attempt: 2,
            capture_status: "failed",
        }),
        children: [],
        children_total: 0,
    },
    pruned: {
        key: "pruned",
        map_index: null,
        status: "failed",
        attempt: 1,
        max_attempts: 3,
        retry_kind: null,
        trace_id: null,
        cache_hit: null,
        error_class: "RuntimeError",
        error_message: "the failure",
        parent: null,
        timeline: [],
        decisions: [],
        decisions_possibly_pruned: true,
        decisions_truncated: false,
        decisions_next_cursor: null,
        io: io({ capture_pruned: true }),
        children: [],
        children_total: 0,
    },
    done: {
        key: "done",
        job_id: "job-done",
        map_index: null,
        status: "succeeded",
        attempt: 1,
        max_attempts: 1,
        retry_kind: null,
        trace_id: null,
        cache_hit: null,
        error_class: null,
        error_message: null,
        parent: null,
        timeline: [],
        wf_route: { chosen: [{ arm: "Ingest", target: "route.item:Ingest" }], skipped: [] },
        wf_skip: null,
        wf_exit: null,
        blocking_reason: null,
        upstream: [
            {
                parent_id: "p-1",
                step_key: "src",
                map_index: null,
                status: "succeeded",
                result_size_bytes: 12,
                omitted_reason: null,
                value: { note: "masked" },
                truncated: false,
                note: null,
            },
            {
                parent_id: "p-2",
                step_key: "failed-parent",
                map_index: null,
                status: "failed",
                result_size_bytes: null,
                omitted_reason: "not_succeeded",
                value: null,
                truncated: false,
                note: null,
            },
            {
                parent_id: "p-3",
                step_key: "oversized-parent",
                map_index: null,
                status: "succeeded",
                result_size_bytes: 900000,
                omitted_reason: "budget_exceeded",
                value: null,
                truncated: false,
                note: null,
            },
            {
                parent_id: "p-4",
                step_key: "later-parent",
                map_index: null,
                status: "succeeded",
                result_size_bytes: 12,
                omitted_reason: "parent_limit",
                value: null,
                truncated: false,
                note: null,
            },
        ],
        upstream_total: 104,
        decisions: [
            {
                event_id: 1,
                occurred_at: "2026-09-27T12:00:00Z",
                origin: "actor",
                name: "route.choice",
                outcome: "approve",
                reason: "the actor's reason",
                alternatives: ["approve", "reject"],
                correlation_key: null,
                data: { note: "ok" },
                step_key: "done",
                map_index: null,
                attempt: 1,
                iteration: 0,
            },
        ],
        can_fork: true,
        decisions_possibly_pruned: false,
        decisions_truncated: true,
        decisions_next_cursor: "2026-09-27T12:00:00+00:00|1",
        io: io({
            result: { text: JSON.stringify(HOSTILE_SCRIPT), truncated: false, walk_note: WALK_NOTE },
        }),
        children: [
            { map_index: 0, status: "succeeded", attempt: 1, max_attempts: 1, error_class: null },
            { map_index: 1, status: "succeeded", attempt: 1, max_attempts: 1, error_class: null },
        ],
        children_total: 8,
    },
    masked: {
        key: "masked",
        job_id: "job-masked",
        map_index: null,
        status: "succeeded",
        attempt: 1,
        max_attempts: 1,
        retry_kind: null,
        trace_id: null,
        cache_hit: null,
        error_class: null,
        error_message: null,
        parent: null,
        timeline: [],
        can_fork: true,
        io: io({
            result: { text: '{"token": "***"}', truncated: false, redacted: true },
        }),
        children: [],
        children_total: 0,
    },
    cut: {
        key: "cut",
        job_id: "job-cut",
        map_index: null,
        status: "succeeded",
        attempt: 1,
        max_attempts: 1,
        retry_kind: null,
        trace_id: null,
        cache_hit: null,
        error_class: null,
        error_message: null,
        parent: null,
        timeline: [],
        can_fork: true,
        io: io({
            result: { text: '{"note": "…__WALK_PRUNED__"}', truncated: true, value_truncated: false, redacted: false },
        }),
        children: [],
        children_total: 0,
    },
    valueCut: {
        key: "valueCut",
        job_id: "job-value-cut",
        map_index: null,
        status: "succeeded",
        attempt: 1,
        max_attempts: 1,
        retry_kind: null,
        trace_id: null,
        cache_hit: null,
        error_class: null,
        error_message: null,
        parent: null,
        timeline: [],
        can_fork: true,
        io: io({
            result: { text: '["prefix-only"]', truncated: false, value_truncated: true, redacted: false },
        }),
        children: [],
        children_total: 0,
    },
};

function panelPayloadFor(url) {
    const key = decodeURIComponent(url.split("/nodes/")[1].split("?")[0]);
    const payload = PANEL_PAYLOADS[key];
    if (!payload) throw new Error("the harness serves no panel payload for " + key);
    if (url.includes("decisions_cursor=")) {
        const isPageTwo = url.includes("%7C1");
        if (isPageTwo) {
            return {
                decisions: [
                    {
                        event_id: 2,
                        occurred_at: "2026-09-27T12:00:01Z",
                        origin: "actor",
                        name: "route.choice",
                        outcome: "continue",
                        reason: null,
                        alternatives: [],
                        correlation_key: null,
                        data: null,
                        step_key: key,
                        map_index: null,
                        attempt: 1,
                        iteration: 1,
                    },
                ],
                decisions_possibly_pruned: false,
                decisions_truncated: true,
                decisions_next_cursor: "2026-09-27T12:00:01+00:00|2",
            };
        }
        return {
            decisions: [
                {
                    event_id: 3,
                    occurred_at: "2026-09-27T12:00:02Z",
                    origin: "actor",
                    name: "route.followup",
                    outcome: "finish",
                    reason: null,
                    alternatives: [],
                    correlation_key: null,
                    data: null,
                    step_key: key,
                    map_index: null,
                    attempt: 1,
                    iteration: 2,
                },
            ],
            decisions_possibly_pruned: false,
            decisions_truncated: false,
            decisions_next_cursor: null,
        };
    }
    const mapMatch = url.match(/[?&]map_index=(\d+)/);
    if (mapMatch) {
        return Object.assign({}, payload, { map_index: Number(mapMatch[1]), can_fork: false });
    }
    return payload;
}

// ── DOM helpers over the real jsdom window ──────────────────────────────

function mustQuery(root, selector) {
    const found = root.querySelector(selector);
    if (!found) throw new Error("missing element in rendered template: " + selector);
    return found;
}

function rowFor(doc, cssEscape, key) {
    return mustQuery(doc, '[data-wf-node-row="' + cssEscape(key) + '"]');
}

function liveRetryForm(row, key) {
    const form = row.querySelector('[data-wf-node-actions] [data-wf-form="rerun-node"]');
    if (!form) throw new Error("the failed row " + key + " carries no live retry form");
    return form;
}

function fieldValue(form, name) {
    const input = form.querySelector('[name="' + name + '"]');
    return input ? input.value : null;
}

function graphFacts(node) {
    return {
        tabindex: node.getAttribute("tabindex"),
        role: node.getAttribute("role"),
        ariaLabel: node.getAttribute("aria-label"),
        // SVG elements expose class via the attribute in browsers (className is
        // an SVGAnimatedString rather than a plain string).
        className: node.getAttribute("class") || "",
    };
}

function ioBlocks(panelIo) {
    // renderIo appends a header <div> + a <pre> per block.
    return Array.from(panelIo.children).reduce((blocks, child) => {
        if (child.tagName === "DIV") blocks.push({ header: child.textContent, body: "" });
        if (child.tagName === "PRE" && blocks.length) {
            blocks[blocks.length - 1].body = child.textContent;
        }
        return blocks;
    }, []);
}

function panelFacts(page) {
    const blocks = ioBlocks(page.panelIo);
    return {
        key: page.panelKey.textContent,
        headers: blocks.map((block) => block.header),
        bodies: blocks.map((block) => block.body),
        text: page.panelBody.textContent,
        hidden: page.panel.classList.contains("hidden"),
        errorHidden: page.panelError.classList.contains("hidden"),
        errorText: page.panelError.textContent,
        scrollTabIndexes: Array.from(page.panelBody.querySelectorAll("pre")).map((pre) =>
            pre.getAttribute("tabindex")
        ),
        jobHref: page.panelJobLink ? page.panelJobLink.getAttribute("href") : null,
        jobHidden: page.panelJobLink ? page.panelJobLink.classList.contains("hidden") : null,
    };
}

function dispatchSubmit(domWindow, form) {
    const event = new domWindow.Event("submit", { bubbles: true, cancelable: true });
    form.dispatchEvent(event);
    return event;
}

// The confirm guard's own contract: one dialog per submit, and a declined
// dialog submits nothing.
function confirmGuard(page, form) {
    page.confirmAnswer = false;
    page.confirms.length = 0;
    const declined = dispatchSubmit(page.domWindow, form);
    const declinedMessages = page.confirms.slice();
    page.confirmAnswer = true;
    page.confirms.length = 0;
    const accepted = dispatchSubmit(page.domWindow, form);
    const acceptedMessages = page.confirms.slice();
    return {
        declinedMessages,
        declinedPrevented: declined.defaultPrevented,
        acceptedMessages,
        acceptedPrevented: accepted.defaultPrevented,
    };
}

function note(form) {
    const last = form.lastElementChild;
    return last ? { text: last.textContent, className: last.className } : null;
}

function frame(page, state) {
    const stream = page.eventSources[page.eventSources.length - 1];
    stream.handlers.run_state({ data: JSON.stringify(state) });
}

function requestsSince(page, count) {
    return page.requests.slice(count).map((request) => request.url);
}

// ── the scenario ────────────────────────────────────────────────────────

async function pageScenario() {
    const payload = JSON.parse(fs.readFileSync(0, "utf8"));
    const runId = payload.runId;
    const basePath = payload.basePath;
    const hostileKey = payload.hostileKey;

    const dom = new JSDOM(payload.html, {
        url: "http://test" + basePath + "/workflows/" + runId,
    });
    const domWindow = dom.window;

    try {
        const doc = domWindow.document;
        const cssEscape = domWindow.CSS.escape.bind(domWindow.CSS);

        // Record every innerHTML assignment made by workflows.js while still
        // delegating to jsdom's real HTML/SVG parser.
        const markupWrites = [];
        const innerHtmlDescriptor = Object.getOwnPropertyDescriptor(
            domWindow.Element.prototype,
            "innerHTML"
        );
        Object.defineProperty(domWindow.Element.prototype, "innerHTML", {
            configurable: true,
            enumerable: innerHtmlDescriptor.enumerable,
            get() {
                return innerHtmlDescriptor.get.call(this);
            },
            set(value) {
                markupWrites.push({ tag: this.tagName, markup: String(value) });
                innerHtmlDescriptor.set.call(this, value);
            },
        });

        const page = {
            domWindow,
            document: doc,
            graphHost: mustQuery(doc, "#wf-graph-host"),
            derived: mustQuery(doc, '[data-wf="derived-status"]'),
            panel: mustQuery(doc, "#wf-panel"),
            panelKey: mustQuery(doc, '#wf-panel [data-panel="key"]'),
            panelBody: mustQuery(doc, '#wf-panel [data-panel="body"]'),
            panelError: mustQuery(doc, '#wf-panel [data-panel="error"]'),
            panelIo: mustQuery(doc, '#wf-panel [data-panel="io"]'),
            panelJobLink: doc.querySelector('#wf-panel [data-panel="job-link"]'),
            rerunForm: mustQuery(doc, 'form[data-wf-form="rerun-run"]'),
            abandonForm: mustQuery(doc, 'form[data-wf-form="abandon"]'),
            resolveForm: mustQuery(doc, 'form[data-wf-form="resolve"]'),
            requests: [],
            confirms: [],
            eventSources: [],
            deferredPanels: [],
            deferPanels: false,
            confirmAnswer: true,
        };

        class EventSourceStub {
            constructor(url) {
                this.url = String(url);
                this.handlers = {};
                page.eventSources.push(this);
            }
            addEventListener(name, handler) {
                this.handlers[name] = handler;
            }
            close() {}
        }

        let resolveCount = 0;
        let abandonCount = 0;
        let forkCount = 0;
        const fetchStub = (url, options) => {
            const request = {
                url: String(url),
                method: (options && options.method) || "GET",
            };
            if (options && options.body && typeof options.body.entries === "function") {
                request.fields = Object.fromEntries(options.body.entries());
            }
            page.requests.push(request);
            let body;
            let rawText = null;
            let responseOk = true;
            let responseStatus = 200;
            if (request.url.endsWith("/resolve")) {
                body =
                    resolveCount === 0
                        ? { status: "delivered" }
                        : resolveCount === 1
                          ? { status: "no-op", reason: "already resolved by an earlier submit" }
                          : { status: "refused", reason: "the hold expired before this resolve" };
                resolveCount += 1;
            } else if (request.url.endsWith("/abandon")) {
                body =
                    abandonCount === 0
                        ? { status: "delivered" }
                        : abandonCount === 1
                          ? { status: "no-op", reason: "already abandoned by an earlier submit" }
                          : { status: "refused", reason: "the hold expired before this abandon" };
                abandonCount += 1;
            } else if (request.url.endsWith("/fork")) {
                if (forkCount === 0) {
                    // The lost response: the fork committed, but the client
                    // never saw it; the submit must retry with the same
                    // idempotency key.
                    forkCount += 1;
                    return Promise.reject(new Error("the network dropped the response"));
                }
                if (forkCount === 1) {
                    body = {
                        status: "forked",
                        run_id: "run-forked-1",
                        created: true,
                        url: basePath + "/workflows/run-forked-1",
                    };
                } else if (forkCount === 2) {
                    body = { detail: "override is not valid JSON" };
                    responseOk = false;
                    responseStatus = 400;
                } else if (forkCount === 3) {
                    body = { detail: "gateway timeout" };
                    responseOk = false;
                    responseStatus = 504;
                } else if (forkCount === 4) {
                    rawText = '{"status":"forked",';
                    responseOk = true;
                    responseStatus = 200;
                } else {
                    body = {
                        status: "forked",
                        run_id: "run-forked-2",
                        created: true,
                        url: basePath + "/workflows/run-forked-2",
                    };
                }
                forkCount += 1;
            } else {
                body = panelPayloadFor(request.url);
            }
            const response = {
                ok: responseOk,
                status: responseStatus,
                json: () => Promise.resolve(body),
                text: () => Promise.resolve(rawText !== null ? rawText : JSON.stringify(body)),
            };
            if (page.deferPanels && request.url.includes("/nodes/")) {
                return new Promise((resolve) => {
                    page.deferredPanels.push({ url: request.url, resolve: () => resolve(response) });
                });
            }
            return Promise.resolve(response);
        };

        domWindow.EventSource = EventSourceStub;
        domWindow.__wfSeq = 0;
        domWindow.confirm = (message) => {
            page.confirms.push(String(message));
            return page.confirmAnswer;
        };
        domWindow.mermaid = {
            initialize() {},
            render() {
                return Promise.resolve({ svg: MERMAID_MARKUP });
            },
        };
        domWindow.fetch = fetchStub;

        const define = (name, value) =>
            Object.defineProperty(global, name, {
                value,
                writable: true,
                configurable: true,
                enumerable: false,
            });
        define("window", domWindow);
        define("document", doc);
        define("CSS", domWindow.CSS);
        define("EventSource", EventSourceStub);
        define("FormData", domWindow.FormData);
        define("performance", { now: () => 0 });
        define("fetch", fetchStub);

        const facts = {};
        require(STATIC_JS);
        await settleAll();

        const graphNodeFor = (key) =>
            mustQuery(page.graphHost, '[data-node-key="' + cssEscape(key) + '"]');
        const soloRow = rowFor(doc, cssEscape, "solo");
        const hostileRow = rowFor(doc, cssEscape, hostileKey);

        // ── boot: the graph binds once, then the stream connects ────────
        facts.boot = {
            runId,
            basePath,
            eventSourceUrl: page.eventSources[0].url,
            eventSourceCount: page.eventSources.length,
            graphNode: graphFacts(graphNodeFor("solo")),
        };

        // ── the live frame patch: a node that fails while you watch ─────
        frame(page, {
            seq: 2,
            run_id: runId,
            status: "failed",
            root_status: "failed",
            map_done: 0,
            map_children: 0,
            nodes: [
                Object.assign(snapshotNode("solo", "failed", "RuntimeError"), {
                    blocking_reason: "join",
                    wf_skip: { cause: "route" },
                }),
                snapshotNode(hostileKey, "failed", "KeyError"),
            ],
        });
        await settleAll();

        const liveForm = liveRetryForm(soloRow, "solo");
        const hostileForm = liveRetryForm(hostileRow, hostileKey);
        facts.frames = {
            errorCell: mustQuery(soloRow, "[data-wf-node-error]").textContent,
            chipClass: mustQuery(soloRow, "[data-wf-node-chip]").className,
            // Read the content attribute rather than form.action (which real
            // browsers and happy-dom resolve against window.location.origin).
            retryAction: liveForm.getAttribute("action"),
            retryMethod: liveForm.method,
            retryConfirm: liveForm.getAttribute("data-confirm"),
            retryCsrf: fieldValue(liveForm, "csrf_token"),
            hostileErrorCell: mustQuery(hostileRow, "[data-wf-node-error]").textContent,
            hostileRetryAction: hostileForm.getAttribute("action"),
            decisionCell: mustQuery(soloRow, "[data-wf-node-decisions]").textContent,
        };
        facts.liveFormConfirm = confirmGuard(page, liveForm);

        // ── a duplicate or older frame never overwrites a fresh one ─────
        for (const staleSeq of [2, 1]) {
            frame(page, {
                seq: staleSeq,
                run_id: runId,
                status: "cancelled",
                root_status: "cancelled",
                map_done: 0,
                map_children: 0,
                nodes: [snapshotNode("solo", "cancelled")],
            });
        }
        await settleAll();
        facts.staleFrame = {
            derived: page.derived.textContent,
            cursor: domWindow.__wfSeq,
            errorCell: mustQuery(soloRow, "[data-wf-node-error]").textContent,
            chipText: mustQuery(soloRow, "[data-wf-node-chip]").textContent,
        };

        // ── the unknown status falls back to the pending face ───────────
        frame(page, {
            seq: 3,
            run_id: runId,
            status: "running",
            root_status: "running",
            map_done: 0,
            map_children: 0,
            nodes: [
                snapshotNode("solo", "exploded status"),
                snapshotNode(hostileKey, "failed", "KeyError"),
                snapshotNode("pruned", "failed", "RuntimeError"),
                snapshotNode("done", "succeeded"),
                snapshotNode("masked", "succeeded"),
                snapshotNode("cut", "succeeded"),
                snapshotNode("valueCut", "succeeded"),
            ],
        });
        await settleAll();
        facts.unknownStatus = {
            chipClass: mustQuery(soloRow, "[data-wf-node-chip]").className,
            chipText: mustQuery(soloRow, "[data-wf-node-chip]").textContent,
            graphClass: graphNodeFor("solo").getAttribute("class") || "",
            decisionCellCleared: mustQuery(soloRow, "[data-wf-node-decisions]").textContent,
        };
        const soloActions = mustQuery(soloRow, "[data-wf-node-actions]");
        facts.frames.affordanceRemoved =
            soloActions.textContent === "\u2014" &&
            soloActions.querySelector('[data-wf-form="rerun-node"]') === null;
        facts.frames.errorCellCleared = mustQuery(soloRow, "[data-wf-node-error]").textContent;

        // ── keyboard activation: Enter and Space open the panel, Tab does not
        const fireKey = (target, key) => {
            const event = new domWindow.KeyboardEvent("keydown", {
                key,
                bubbles: true,
                cancelable: true,
            });
            target.dispatchEvent(event);
            return event;
        };

        let before = page.requests.length;
        const enter = fireKey(graphNodeFor("solo"), "Enter");
        await settleAll();
        const enterFacts = {
            prevented: enter.defaultPrevented,
            urls: requestsSince(page, before),
        };
        facts.panel = { failed: panelFacts(page) };
        const failedHasForkForm = !!page.panelBody.querySelector('[data-wf-form="fork-node"]');

        before = page.requests.length;
        const space = fireKey(graphNodeFor("done"), " ");
        await settleAll();
        const spaceFacts = {
            prevented: space.defaultPrevented,
            urls: requestsSince(page, before),
        };
        facts.panel.succeeded = panelFacts(page);

        before = page.requests.length;
        const tab = fireKey(graphNodeFor("solo"), "Tab");
        await settleAll();
        facts.keyboard = {
            enter: enterFacts,
            space: spaceFacts,
            tab: { prevented: tab.defaultPrevented, urls: requestsSince(page, before) },
        };

        // ── the click listener, and the panel's pruned-capture arm ──────
        before = page.requests.length;
        graphNodeFor("pruned").dispatchEvent(
            new domWindow.MouseEvent("click", { bubbles: true, cancelable: true })
        );
        await settleAll();
        facts.panel.clickUrls = requestsSince(page, before);
        facts.panel.pruned = panelFacts(page);

        // ── the nodes table rows open the panel; interactive controls stay ──
        before = page.requests.length;
        mustQuery(soloRow, "td").dispatchEvent(
            new domWindow.MouseEvent("click", { bubbles: true, cancelable: true })
        );
        await settleAll();
        const rowClickUrls = requestsSince(page, before);

        const doneRow = rowFor(doc, cssEscape, "done");
        const doneOpen = mustQuery(doneRow, '[data-wf-node-open="done"]');
        before = page.requests.length;
        doneOpen.dispatchEvent(
            new domWindow.MouseEvent("click", { bubbles: true, cancelable: true })
        );
        await settleAll();
        const openerClickUrls = requestsSince(page, before);
        before = page.requests.length;
        doneOpen.dispatchEvent(
            new domWindow.KeyboardEvent("keydown", {
                key: "Enter",
                bubbles: true,
                cancelable: true,
            })
        );
        await settleAll();
        const openerKeyUrls = requestsSince(page, before);
        before = page.requests.length;
        doneOpen.dispatchEvent(
            new domWindow.KeyboardEvent("keydown", {
                key: " ",
                bubbles: true,
                cancelable: true,
            })
        );
        await settleAll();
        const openerSpaceUrls = requestsSince(page, before);

        before = page.requests.length;
        mustQuery(doneRow, "[data-wf-node-job-link]").dispatchEvent(
            new domWindow.MouseEvent("click", { bubbles: true, cancelable: true })
        );
        await settleAll();
        const jobLinkClickUrls = requestsSince(page, before);

        before = page.requests.length;
        const hostileRetryField = mustQuery(
            hostileRow,
            '[data-wf-form="rerun-node"] input[name="csrf_token"]'
        );
        hostileRetryField.dispatchEvent(
            new domWindow.MouseEvent("click", { bubbles: true, cancelable: true })
        );
        await settleAll();
        const interactiveClickUrls = requestsSince(page, before);
        const donePanelBeforeMore = panelFacts(page);
        const panelHeading = mustQuery(doc, '#wf-panel [data-panel="heading"]');
        const panelStatus = mustQuery(doc, '#wf-panel [data-panel="status"]');
        const openFocusOnHeading = doc.activeElement === panelHeading;
        const openAnnouncement = panelStatus.textContent;
        const loadMoreBtn = mustQuery(page.panelBody, '[data-panel-decisions-more="1"]');
        loadMoreBtn.focus();
        before = page.requests.length;
        loadMoreBtn.dispatchEvent(
            new domWindow.MouseEvent("click", { bubbles: true, cancelable: true })
        );
        await settleAll();
        const loadMorePage2Urls = requestsSince(page, before);
        const loadMoreSameButton =
            page.panelBody.querySelector('[data-panel-decisions-more="1"]') === loadMoreBtn;
        const loadMoreFocusKeptOnButton = doc.activeElement === loadMoreBtn;
        const loadMorePage2Announcement = panelStatus.textContent;

        before = page.requests.length;
        loadMoreBtn.dispatchEvent(
            new domWindow.MouseEvent("click", { bubbles: true, cancelable: true })
        );
        await settleAll();
        const loadMorePage3Urls = requestsSince(page, before);
        const loadMoreUrls = loadMorePage2Urls.concat(loadMorePage3Urls);
        const donePanelAfterMore = panelFacts(page);
        const lastPageFocusTag = doc.activeElement ? doc.activeElement.tagName : null;
        const lastPageFocusDecision = doc.activeElement
            ? doc.activeElement.getAttribute("data-wf-decision")
            : null;
        const loadMorePage3Announcement = panelStatus.textContent;

        const mapChildBtn = mustQuery(page.panelBody, '[data-panel-map-child="1"]');
        const mapChildControl = {
            tagName: mapChildBtn.tagName,
            type: mapChildBtn.getAttribute("type"),
            className: mapChildBtn.className,
        };
        mapChildBtn.focus();
        before = page.requests.length;
        mapChildBtn.click();
        await settleAll();
        const mapChildUrls = requestsSince(page, before);
        const mapChildKey = page.panelKey.textContent;

        const statusRegionCount = page.panel.querySelectorAll('[role="status"]').length;

        facts.nodesTable = {
            rowClickUrls,
            openerClickUrls,
            openerKeyUrls,
            openerSpaceUrls,
            jobLinkClickUrls,
            interactiveClickUrls,
            donePanel: donePanelBeforeMore,
            loadMoreUrls,
            donePanelAfterMore,
            focusAndAnnouncements: {
                openFocusOnHeading,
                openAnnouncement,
                loadMoreSameButton,
                loadMoreFocusKeptOnButton,
                loadMorePage2Announcement,
                lastPageFocusTag,
                lastPageFocusDecision,
                loadMorePage3Announcement,
            },
            mapChild: {
                control: mapChildControl,
                urls: mapChildUrls,
                panelKey: mapChildKey,
            },
            liveRegions: {
                statusRegionCount,
                statusRole: panelStatus.getAttribute("role"),
                statusAriaLive: panelStatus.getAttribute("aria-live"),
                errorRole: page.panelError.getAttribute("role"),
                errorAriaLive: page.panelError.getAttribute("aria-live"),
            },
        };

        // ── a slower earlier read must not replace the latest selection ──
        page.deferPanels = true;
        mustQuery(soloRow, "td").dispatchEvent(
            new domWindow.MouseEvent("click", { bubbles: true, cancelable: true })
        );
        doneOpen.dispatchEvent(
            new domWindow.MouseEvent("click", { bubbles: true, cancelable: true })
        );
        if (page.deferredPanels.length !== 2) {
            throw new Error("expected two deferred panel reads");
        }
        page.deferredPanels[1].resolve();
        await settleAll();
        const latestPanelKey = page.panelKey.textContent;
        page.deferredPanels[0].resolve();
        await settleAll();
        page.deferPanels = false;
        facts.nodesTable.outOfOrderPanel = {
            afterLatest: latestPanelKey,
            afterStale: page.panelKey.textContent,
        };

        // ── the manual override + fork affordance on a succeeded node ───
        const forkForm = mustQuery(page.panelBody, '[data-wf-form="fork-node"]');
        const forkButton = mustQuery(forkForm, 'button[type="submit"]');
        const overrideArea = mustQuery(forkForm, 'textarea[name="override"]');
        const reasonInput = mustQuery(forkForm, 'input[name="reason"]');
        const forkLabels = Array.from(forkForm.querySelectorAll("label")).map(function (label) {
            return { htmlFor: label.htmlFor, text: label.textContent };
        });
        const describedBy = overrideArea.getAttribute("aria-describedby");
        const forkErrorRegion = describedBy ? doc.getElementById(describedBy) : null;
        const forkFeedback = mustQuery(forkForm, '[data-panel-fork-feedback]');
        const forkFacts = {
            failedHasForm: failedHasForkForm,
            action: forkForm.getAttribute("action"),
            method: forkForm.method,
            csrf: fieldValue(forkForm, "csrf_token"),
            overrideValue: overrideArea.value,
            labels: forkLabels,
            describedById: describedBy,
            errorRole: forkErrorRegion ? forkErrorRegion.getAttribute("role") : null,
            feedbackRole: forkFeedback.getAttribute("role"),
            feedbackLive: forkFeedback.getAttribute("aria-live"),
        };
        overrideArea.value = '{"note":"override"}';
        reasonInput.value = "operator override";
        let beforeFork = page.requests.length;
        dispatchSubmit(domWindow, forkForm);
        await settleAll();
        const lostRequest = page.requests[beforeFork];
        forkFacts.lostErrorText = forkErrorRegion.textContent;
        forkFacts.lostErrorHidden = forkErrorRegion.classList.contains("hidden");
        forkFacts.lostButtonEnabled = !forkButton.disabled;
        // The retry after the dropped response must reuse the same retry
        // identity so the server adopts the already-committed fork.
        beforeFork = page.requests.length;
        dispatchSubmit(domWindow, forkForm);
        await settleAll();
        const retriedRequest = page.requests[beforeFork];
        const resultLink = mustQuery(forkForm, '[data-panel-fork-result-link]');
        forkFacts.requestUrl = retriedRequest.url;
        forkFacts.requestMethod = retriedRequest.method;
        forkFacts.requestFields = retriedRequest.fields;
        forkFacts.retryReusedKey =
            !!lostRequest.fields.idempotency_key &&
            lostRequest.fields.idempotency_key === retriedRequest.fields.idempotency_key;
        forkFacts.successText = mustQuery(forkForm, '[data-panel-fork-feedback]').textContent;
        forkFacts.resultHref = resultLink.getAttribute("href");
        forkFacts.resultLinkText = resultLink.textContent;
        forkFacts.errorHiddenAfterSuccess = forkErrorRegion.classList.contains("hidden");
        // A completed attempt resolves the retry identity, and an edit
        // rotates it too: the next submit carries a fresh key.
        overrideArea.value = "{not json";
        dispatchSubmit(domWindow, forkForm);
        await settleAll();
        const refusedRequest = page.requests[page.requests.length - 1];
        forkFacts.rotatedKeyAfterCompletion =
            !!refusedRequest.fields.idempotency_key &&
            refusedRequest.fields.idempotency_key !== retriedRequest.fields.idempotency_key;
        forkFacts.refusedErrorText = forkErrorRegion.textContent;
        forkFacts.refusedErrorHidden = forkErrorRegion.classList.contains("hidden");
        forkFacts.refusedErrorRole = forkErrorRegion.getAttribute("role");
        forkFacts.refusedStatusText = forkFeedback.textContent;

        // Editing the form rotates the retry nonce via the input listener;
        // an HTTP 504 or an unparseable 200 body must keep the nonce across
        // retries until a response confirms the fork succeeded.
        overrideArea.value = '{"note":"retry-after-proxy-error"}';
        overrideArea.dispatchEvent(new domWindow.Event("input", { bubbles: true }));
        beforeFork = page.requests.length;
        dispatchSubmit(domWindow, forkForm);
        await settleAll();
        const proxyTimeoutRequest = page.requests[beforeFork];
        forkFacts.editRotatedKey =
            !!proxyTimeoutRequest.fields.idempotency_key &&
            proxyTimeoutRequest.fields.idempotency_key !== refusedRequest.fields.idempotency_key;
        beforeFork = page.requests.length;
        dispatchSubmit(domWindow, forkForm);
        await settleAll();
        const unparseableResponseRequest = page.requests[beforeFork];
        forkFacts.retryAfterHttpErrorReusedKey =
            !!proxyTimeoutRequest.fields.idempotency_key &&
            proxyTimeoutRequest.fields.idempotency_key ===
                unparseableResponseRequest.fields.idempotency_key;
        beforeFork = page.requests.length;
        dispatchSubmit(domWindow, forkForm);
        await settleAll();
        const confirmedRetryRequest = page.requests[beforeFork];
        forkFacts.retryAfterUnparseableBodyReusedKey =
            !!unparseableResponseRequest.fields.idempotency_key &&
            unparseableResponseRequest.fields.idempotency_key ===
                confirmedRetryRequest.fields.idempotency_key;

        // ── a redacted or truncated result is never pre-filled ─────────
        const noPrefill = {};
        for (const nodeKey of ["masked", "cut", "valueCut"]) {
            const openLink = mustQuery(
                rowFor(doc, cssEscape, nodeKey),
                '[data-wf-node-open="' + nodeKey + '"]'
            );
            openLink.dispatchEvent(
                new domWindow.MouseEvent("click", { bubbles: true, cancelable: true })
            );
            await settleAll();
            const form = page.panelBody.querySelector('[data-wf-form="fork-node"]');
            const area = form ? form.querySelector('textarea[name="override"]') : null;
            const note = form ? form.querySelector('[data-panel-fork-prefill-note]') : null;
            const noteId = note ? note.id : null;
            noPrefill[nodeKey] = {
                formPresent: !!form,
                overrideValue: area ? area.value : null,
                noteText: note ? note.textContent : null,
                describedBy: area ? area.getAttribute("aria-describedby") : null,
                noteDescribesArea: !!(area && noteId && (area.getAttribute("aria-describedby") || "").includes(noteId)),
            };
        }
        forkFacts.noPrefill = noPrefill;
        facts.fork = forkFacts;

        // ── one confirm per rerun on the template's own rerun form ──────
        facts.pageFormConfirm = confirmGuard(page, page.rerunForm);
        facts.templateRerunConfirm = page.rerunForm.getAttribute("data-confirm");

        // ── the abandon door: a declined confirm never abandons ─────────
        page.confirmAnswer = false;
        page.confirms.length = 0;
        let beforeAbandon = page.requests.length;
        const declinedAbandon = dispatchSubmit(domWindow, page.abandonForm);
        const declinedAbandonMessages = page.confirms.slice();
        await settleAll();
        const declinedAbandonUrls = requestsSince(page, beforeAbandon);
        page.confirmAnswer = true;
        page.confirms.length = 0;
        beforeAbandon = page.requests.length;
        const acceptedAbandon = dispatchSubmit(domWindow, page.abandonForm);
        const acceptedAbandonMessages = page.confirms.slice();
        await settleAll();
        const abandonRequests = page.requests.slice(beforeAbandon);
        facts.abandon = {
            declinedMessages: declinedAbandonMessages,
            declinedPrevented: declinedAbandon.defaultPrevented,
            declinedUrls: declinedAbandonUrls,
            acceptedMessages: acceptedAbandonMessages,
            acceptedPrevented: acceptedAbandon.defaultPrevented,
            acceptedUrls: abandonRequests.map((request) => request.url),
            acceptedFields: abandonRequests.length ? abandonRequests[0].fields : null,
            note: note(page.abandonForm),
        };
        const beforeNoOpAbandon = page.requests.length;
        dispatchSubmit(domWindow, page.abandonForm);
        await settleAll();
        facts.abandon.noOpUrls = requestsSince(page, beforeNoOpAbandon);
        facts.abandon.noOpNote = note(page.abandonForm);
        dispatchSubmit(domWindow, page.abandonForm);
        await settleAll();
        facts.abandon.refusedNote = note(page.abandonForm);

        // ── the resolve door: delivered, then the defined no-op ─────────
        before = page.requests.length;
        dispatchSubmit(domWindow, page.resolveForm);
        await settleAll();
        facts.resolve = {
            urls: requestsSince(page, before),
            fields: page.requests[before].fields,
            deliveredNote: note(page.resolveForm),
        };
        dispatchSubmit(domWindow, page.resolveForm);
        await settleAll();
        facts.resolve.noOpNote = note(page.resolveForm);
        dispatchSubmit(domWindow, page.resolveForm);
        await settleAll();
        facts.resolve.refusedNote = note(page.resolveForm);

        facts.markupWrites = markupWrites.slice();
        facts.mermaidMarkup = MERMAID_MARKUP;
        facts.hostile = { markup: HOSTILE_MARKUP, script: HOSTILE_SCRIPT };
        facts.walkNote = WALK_NOTE;
        return facts;
    } finally {
        domWindow.close();
    }
}

(async () => {
    report.result = await stage("page", pageScenario);
    process.stdout.write(JSON.stringify(report));
})();
