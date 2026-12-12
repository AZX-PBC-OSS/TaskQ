"use strict";

/*
 * Drives the real src/taskq/web/static/workflows.js under Node against a
 * recording fake DOM, and prints one JSON report of what the page script did.
 * The assertions live in the Python modules that own the behaviours:
 * tests/web_admin/test_workflows_page.py (the run page's interactions) and
 * tests/web_admin/test_wf_hc_cures_pins.py (the live frame patch and the node
 * panel's render).
 *
 * Only the DOM is faked: loading a DOM implementation would mean a new
 * dependency, and the behaviour under proof is the script's own. The fake
 * parses no markup - a node may declare the subtree its innerHTML would
 * produce, which is how the mermaid renderer's own output reaches the page.
 *
 * Usage: node workflows_page_runtime.js
 */

const path = require("path");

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

const RUN_ID = "018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f";
const BASE_PATH = "/mnt/app";
// A row key an attacker controls end to end: a quote, a closing bracket and a
// space. Dropped into an attribute selector unescaped it is a SyntaxError (the
// browser's failure mode) and the run's live updates go blind.
const HOSTILE_KEY = 'evil"] node';
const HOSTILE_MARKUP = '<img src=x onerror=alert(1)>';
const HOSTILE_SCRIPT = "<script>alert(1)</script>";
const MERMAID_MARKUP = '<svg data-renderer="mermaid"></svg>';
const WALK_NOTE =
    "the display shows the first 9000 characters of 42000 - 33000 not shown";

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

// ── the fake DOM ────────────────────────────────────────────────────────
//
// The observable facts are what the script DID: which listeners fired, which
// attributes/classes/text it wrote, which URLs it fetched.

// Every innerHTML assignment the script made, across detached and attached
// nodes alike - the escaping law's observable form is "no markup ever went
// through innerHTML", and a detached element would hide from a tree walk.
const markupWrites = [];

function cssEscapeName(value) {
    // CSS.escape's contract on the characters a hostile row key carries: any
    // character outside this set is backslash-escaped, so the value stays a
    // legal attribute-selector string whatever it contains.
    return String(value).replace(/[^A-Za-z0-9_\u00a0-\uffff-]/g, (ch) => "\\" + ch);
}

function cssUnescape(value) {
    return value.replace(/\\(.)/g, "$1");
}

const compiledSelectors = new Map();

function compile(selector) {
    const cached = compiledSelectors.get(selector);
    if (cached) return cached;
    const steps = [];
    let rest = String(selector).trim();
    const tag = /^[A-Za-z][A-Za-z0-9]*/.exec(rest);
    if (tag) {
        const wanted = tag[0].toUpperCase();
        steps.push((node) => node.tagName === wanted);
        rest = rest.slice(tag[0].length);
    }
    while (rest.length) {
        const cls = /^\.([\w-]+)/.exec(rest);
        if (cls) {
            const name = cls[1];
            steps.push((node) => node.className.split(/\s+/).includes(name));
            rest = rest.slice(cls[0].length);
            continue;
        }
        const attr = /^\[([\w-]+)(?:="((?:[^"\\]|\\.)*)")?\]/.exec(rest);
        if (attr) {
            const name = attr[1];
            const value = attr[2] === undefined ? null : cssUnescape(attr[2]);
            steps.push((node) => {
                const actual = node.getAttribute(name);
                return actual !== null && (value === null || actual === value);
            });
            rest = rest.slice(attr[0].length);
            continue;
        }
        // A real DOM rejects a selector it cannot parse, and so does this one -
        // exactly the failure an unescaped hostile key produces.
        throw new SyntaxError("unsupported selector: " + selector);
    }
    if (!steps.length) throw new SyntaxError("empty selector");
    const predicate = (node) => steps.every((step) => step(node));
    compiledSelectors.set(selector, predicate);
    return predicate;
}

function descendants(root) {
    const found = [];
    const walk = (node) => {
        node.children.forEach((child) => {
            found.push(child);
            walk(child);
        });
    };
    walk(root);
    return found;
}

function findFirst(root, selector) {
    const predicate = compile(selector);
    return descendants(root).find(predicate) || null;
}

function findAll(root, selector) {
    const predicate = compile(selector);
    return descendants(root).filter(predicate);
}

function checkedClassName(value) {
    // DOMTokenList rejects empty and ASCII-whitespace-bearing tokens. Without
    // this browser rule the fake would hide the live-update blinding that an
    // unsanitised status class causes.
    const name = String(value);
    if (!name) throw new DOMException("The class token is empty", "SyntaxError");
    if (/[\t\n\f\r ]/.test(name)) {
        throw new DOMException("The class token contains whitespace", "InvalidCharacterError");
    }
    return name;
}

function makeElement(tag) {
    const classes = new Set();
    const attributes = {};
    const listeners = {};
    const element = {
        tagName: String(tag).toUpperCase(),
        id: "",
        parentNode: null,
        children: [],
        listeners,
        markupReplacement: null,
        _text: "",
        _html: "",
        appendChild(child) {
            child.parentNode = element;
            element.children.push(child);
            return child;
        },
        removeChild(child) {
            const index = element.children.indexOf(child);
            if (index >= 0) element.children.splice(index, 1);
            child.parentNode = null;
            return child;
        },
        remove() {
            if (element.parentNode) element.parentNode.removeChild(element);
        },
        setAttribute(name, value) {
            attributes[name] = String(value);
            if (name === "id") element.id = attributes[name];
        },
        getAttribute(name) {
            return Object.prototype.hasOwnProperty.call(attributes, name)
                ? attributes[name]
                : null;
        },
        hasAttribute(name) {
            return Object.prototype.hasOwnProperty.call(attributes, name);
        },
        removeAttribute(name) {
            delete attributes[name];
        },
        addEventListener(type, handler) {
            (listeners[type] = listeners[type] || []).push(handler);
        },
        dispatchEvent(event) {
            (listeners[event.type] || []).forEach((handler) => handler(event));
            return !event.defaultPrevented;
        },
        querySelector(selector) {
            return findFirst(element, selector);
        },
        querySelectorAll(selector) {
            return findAll(element, selector);
        },
        closest(selector) {
            const predicate = compile(selector);
            let cursor = element;
            while (cursor) {
                if (predicate(cursor)) return cursor;
                cursor = cursor.parentNode;
            }
            return null;
        },
    };
    Object.defineProperty(element, "className", {
        get: () => Array.from(classes).join(" "),
        set: (value) => {
            classes.clear();
            String(value)
                .split(/\s+/)
                .filter(Boolean)
                .forEach((name) => classes.add(name));
        },
    });
    element.classList = {
        add: (...names) => names.forEach((name) => classes.add(checkedClassName(name))),
        remove: (...names) => names.forEach((name) => classes.delete(checkedClassName(name))),
        contains: (name) => classes.has(name),
    };
    // The attributes a form/input property reflects (the browser's IDL
    // contract): the script sets these as properties and the page addresses
    // them as attributes.
    ["name", "type", "action", "method"].forEach((property) => {
        Object.defineProperty(element, property, {
            get: () =>
                Object.prototype.hasOwnProperty.call(attributes, property)
                    ? attributes[property]
                    : "",
            set: (value) => {
                attributes[property] = String(value);
            },
            configurable: true,
        });
    });
    // input.value is the live value, seeded from the rendered attribute.
    let valueSlot = null;
    Object.defineProperty(element, "value", {
        get: () =>
            valueSlot !== null
                ? valueSlot
                : Object.prototype.hasOwnProperty.call(attributes, "value")
                  ? attributes["value"]
                  : "",
        set: (value) => {
            valueSlot = String(value);
        },
        configurable: true,
    });
    Object.defineProperty(element, "textContent", {
        get: () => element._text + element.children.map((child) => child.textContent).join(""),
        set: (value) => {
            element.children.forEach((child) => {
                child.parentNode = null;
            });
            element.children = [];
            element._text = value === null || value === undefined ? "" : String(value);
        },
    });
    Object.defineProperty(element, "innerHTML", {
        get: () => element._html,
        set: (value) => {
            markupWrites.push({ tag: element.tagName, markup: String(value) });
            element.children.forEach((child) => {
                child.parentNode = null;
            });
            element.children = [];
            element._text = "";
            element._html = String(value);
            if (element.markupReplacement) element.appendChild(element.markupReplacement);
        },
    });
    return element;
}

function element(tag, options) {
    const node = makeElement(tag);
    const opts = options || {};
    if (opts.id !== undefined) node.setAttribute("id", opts.id);
    if (opts.className !== undefined) node.className = opts.className;
    if (opts.attrs) {
        Object.entries(opts.attrs).forEach(([name, value]) => node.setAttribute(name, value));
    }
    if (opts.text !== undefined) node.textContent = opts.text;
    (opts.children || []).forEach((child) => node.appendChild(child));
    return node;
}

function makeDocument(root) {
    root.getElementById = (id) => descendants(root).find((node) => node.id === id) || null;
    root.createElement = (tag) => makeElement(tag);
    root.createElementNS = (_namespace, tag) => makeElement(tag);
    return root;
}

function fire(target, type, extra) {
    const event = { type, target, defaultPrevented: false };
    event.preventDefault = () => {
        event.defaultPrevented = true;
    };
    Object.assign(event, extra || {});
    target.dispatchEvent(event);
    return event;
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

// ── the page as the server renders it ───────────────────────────────────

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
    };
}

function buildPage() {
    const boot = {
        runId: RUN_ID,
        basePath: BASE_PATH,
        mermaid: "graph TB",
        state: {
            seq: 0,
            run_id: RUN_ID,
            status: "running",
            root_status: "running",
            map_done: 0,
            map_children: 0,
            nodes: [snapshotNode("solo", "running"), snapshotNode(HOSTILE_KEY, "running")],
        },
        streamUrl: BASE_PATH + "/api/runs/" + RUN_ID + "/stream",
    };

    // ── the node table: the collapsed projection the SSE stream patches ──
    const rows = {};
    const actionsCells = {};
    function makeRow(key) {
        const actions = element("td", { attrs: { "data-wf-node-actions": "" }, text: "-" });
        actionsCells[key] = actions;
        const row = element("tr", {
            attrs: { "data-wf-node-row": key },
            children: [
                element("td", { text: key }),
                element("td", {
                    children: [
                        element("span", {
                            className: "b chip-running",
                            text: "running",
                            attrs: { "data-wf-node-chip": "" },
                        }),
                    ],
                }),
                element("td", { attrs: { "data-wf-node-map": "" }, text: "-" }),
                element("td", { attrs: { "data-wf-node-hold": "" }, text: "-" }),
                element("td", { attrs: { "data-wf-node-error": "" }, text: "-" }),
                actions,
            ],
        });
        rows[key] = row;
        return row;
    }
    const nodeTable = element("div", {
        attrs: { "data-wf-node-table": "", "data-csrf": "the-csrf-token" },
        children: [
            element("table", {
                children: ["solo", HOSTILE_KEY, "pruned", "done"].map(makeRow),
            }),
        ],
    });

    // ── the graph: what mermaid renders from the server's rows ───────────
    const svg = element("svg");
    const graphNodes = {};
    ["solo", "pruned", "done"].forEach((key) => {
        const g = element("g", {
            id: "flowchart-" + key + "-1",
            className: "node",
            children: [element("polygon")],
        });
        graphNodes[key] = g;
        svg.appendChild(g);
    });
    const graphHost = element("div", { id: "wf-graph-host" });
    graphHost.markupReplacement = svg;

    // ── the page's inert JSON islands and live surfaces ──────────────────
    const statusIsland = element("script", {
        id: "taskq-status-classes",
        text: JSON.stringify({
            chip: {
                pending: "chip-pending",
                scheduled: "chip-scheduled",
                running: "chip-running",
                succeeded: "chip-succeeded",
                failed: "chip-failed",
                cancelled: "chip-cancelled",
            },
            text: {},
            badgeBase: "b ",
        }),
    });
    const bootIsland = element("script", {
        attrs: { id: "wf-boot" },
        text: JSON.stringify(boot),
    });
    const derived = element("strong", { attrs: { "data-wf": "derived-status" }, text: "running" });
    const mapCounter = element("span", { attrs: { "data-wf": "map-counter" }, text: "0/0" });
    const streamState = element("div", {
        attrs: { "data-wf": "stream-state", "data-stream-state": "connecting" },
        text: "connecting...",
    });

    // ── the operator doors' forms ────────────────────────────────────────
    const rerunForm = element("form", {
        attrs: {
            method: "post",
            action: BASE_PATH + "/api/runs/" + RUN_ID + "/rerun",
            "data-wf-form": "rerun-run",
            "data-confirm": "Rerun this flow? Every FAILED node re-opens.",
        },
        children: [
            element("input", {
                attrs: { type: "hidden", name: "csrf_token", value: "the-csrf-token" },
            }),
            element("button", { attrs: { type: "submit" }, text: "Rerun failed nodes" }),
        ],
    });
    const abandonForm = element("form", {
        attrs: {
            "data-wf-form": "abandon",
            "data-hold-id": "hold-1",
            "data-confirm": "abandon this hold? the wait fails closed",
        },
        children: [
            element("input", {
                attrs: { type: "hidden", name: "csrf_token", value: "the-csrf-token" },
            }),
            element("button", { attrs: { type: "submit" }, text: "Abandon" }),
        ],
    });
    const decision = element("textarea", { attrs: { name: "decision" } });
    decision.value = '{"verdict": "approve"}';
    const resolveForm = element("form", {
        attrs: { "data-wf-form": "resolve", "data-hold-id": "hold-1" },
        children: [
            decision,
            element("input", {
                attrs: { type: "hidden", name: "csrf_token", value: "the-csrf-token" },
            }),
        ],
    });

    // ── the node detail panel ────────────────────────────────────────────
    const panelKey = element("span", { attrs: { "data-panel": "key" } });
    const panelError = element("div", { className: "hidden", attrs: { "data-panel": "error" } });
    const panelBody = element("div", { className: "hidden", attrs: { "data-panel": "body" } });
    const panelIo = element("div", { className: "hidden", attrs: { "data-panel": "io" } });
    const panelLoading = element("div", { attrs: { "data-panel": "loading" }, text: "loading..." });
    const panel = element("div", {
        id: "wf-panel",
        className: "hidden",
        children: [
            element("h3", { children: [panelKey] }),
            element("button", { attrs: { "data-panel": "close" }, text: "close" }),
            panelLoading,
            panelError,
            panelBody,
            panelIo,
        ],
    });

    const documentRoot = makeDocument(
        element("#document", {
            children: [
                statusIsland,
                bootIsland,
                derived,
                mapCounter,
                streamState,
                nodeTable,
                graphHost,
                rerunForm,
                abandonForm,
                resolveForm,
                panel,
            ],
        })
    );

    return {
        document: documentRoot,
        graphHost,
        graphNodes,
        rows,
        actionsCells,
        panel,
        panelKey,
        panelBody,
        panelError,
        panelIo,
        derived,
        rerunForm,
        abandonForm,
        resolveForm,
        requests: [],
        confirms: [],
        eventSources: [],
        confirmAnswer: true,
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
        io: io({ capture_pruned: true }),
        children: [],
        children_total: 0,
    },
    done: {
        key: "done",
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
        io: io({
            result: { text: HOSTILE_SCRIPT, truncated: false, walk_note: WALK_NOTE },
        }),
        children: [
            { map_index: 0, status: "succeeded", attempt: 1, max_attempts: 1, error_class: null },
            { map_index: 1, status: "succeeded", attempt: 1, max_attempts: 1, error_class: null },
        ],
        children_total: 8,
    },
};

function panelPayloadFor(url) {
    const key = decodeURIComponent(url.split("/nodes/")[1].split("?")[0]);
    const payload = PANEL_PAYLOADS[key];
    if (!payload) throw new Error("the harness serves no panel payload for " + key);
    return payload;
}

// ── the scenario ────────────────────────────────────────────────────────

function installGlobals(page) {
    const eventSourceClass = class EventSourceStub {
        constructor(url) {
            this.url = String(url);
            this.handlers = {};
            page.eventSources.push(this);
        }
        addEventListener(name, handler) {
            this.handlers[name] = handler;
        }
        close() {}
    };
    // The script probes window.EventSource AND constructs the bare global - both
    // are the same class here.
    const windowStub = {
        document: page.document,
        EventSource: eventSourceClass,
        __wfSeq: 0,
        confirm(message) {
            page.confirms.push(String(message));
            return page.confirmAnswer;
        },
        mermaid: {
            initialize() {},
            render() {
                return Promise.resolve({ svg: MERMAID_MARKUP });
            },
        },
    };
    let resolveCount = 0;
    let abandonCount = 0;
    const define = (name, value) =>
        Object.defineProperty(global, name, {
            value,
            writable: true,
            configurable: true,
            enumerable: false,
        });
    define("window", windowStub);
    define("document", page.document);
    define("CSS", { escape: cssEscapeName });
    define("EventSource", eventSourceClass);
    define("performance", { now: () => 0 });
    define("fetch", (url, options) => {
        const request = { url: String(url), method: (options && options.method) || "GET" };
        if (options && options.body && typeof options.body.entries === "function") {
            request.fields = Object.fromEntries(options.body.entries());
        }
        page.requests.push(request);
        let body;
        if (request.url.endsWith("/resolve")) {
            // The door's own outcomes: delivered, the defined idempotent no-op,
            // then a reachable refusal (for example, an expired hold).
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
        } else {
            body = panelPayloadFor(request.url);
        }
        return Promise.resolve({ ok: true, status: 200, json: () => Promise.resolve(body) });
    });
    return windowStub;
}

function frame(page, state) {
    const stream = page.eventSources[page.eventSources.length - 1];
    stream.handlers.run_state({ data: JSON.stringify(state) });
}

function requestsSince(page, count) {
    return page.requests.slice(count).map((request) => request.url);
}

function field(form, name) {
    const input = form.children.find((child) => child.getAttribute("name") === name);
    return input ? input.value : null;
}

function liveRetryForm(page, key) {
    const form = page.actionsCells[key].children.find(
        (child) => child.getAttribute("data-wf-form") === "rerun-node"
    );
    if (!form) throw new Error("the failed row " + key + " carries no live retry form");
    return form;
}

function graphFacts(node) {
    return {
        tabindex: node.getAttribute("tabindex"),
        role: node.getAttribute("role"),
        ariaLabel: node.getAttribute("aria-label"),
        className: node.className,
    };
}

function ioBlocks(page) {
    // renderIo appends a header + a <pre> per block: the pairs are the render's
    // observable output.
    return page.panelIo.children.reduce((blocks, child) => {
        if (child.tagName === "DIV") blocks.push({ header: child.textContent, body: "" });
        if (child.tagName === "PRE" && blocks.length) {
            blocks[blocks.length - 1].body = child.textContent;
        }
        return blocks;
    }, []);
}

function panelFacts(page) {
    const blocks = ioBlocks(page);
    return {
        key: page.panelKey.textContent,
        headers: blocks.map((block) => block.header),
        bodies: blocks.map((block) => block.body),
        text: page.panelBody.textContent,
        hidden: page.panel.classList.contains("hidden"),
        errorHidden: page.panelError.classList.contains("hidden"),
        errorText: page.panelError.textContent,
    };
}

// The confirm guard's own contract: one dialog per submit, and a declined
// dialog submits nothing.
function confirmGuard(page, form) {
    page.confirmAnswer = false;
    page.confirms.length = 0;
    const declined = fire(form, "submit");
    const declinedMessages = page.confirms.slice();
    page.confirmAnswer = true;
    page.confirms.length = 0;
    const accepted = fire(form, "submit");
    const acceptedMessages = page.confirms.slice();
    return {
        declinedMessages,
        declinedPrevented: declined.defaultPrevented,
        acceptedMessages,
        acceptedPrevented: accepted.defaultPrevented,
    };
}

function lastChild(node) {
    return node.children[node.children.length - 1];
}

function note(form) {
    const last = lastChild(form);
    return last ? { text: last.textContent, className: last.className } : null;
}

async function pageScenario() {
    const page = buildPage();
    const windowStub = installGlobals(page);
    const facts = {};

    require(STATIC_JS);
    await settleAll();

    // ── boot: the graph binds once, then the stream connects ────────────
    facts.boot = {
        runId: RUN_ID,
        basePath: BASE_PATH,
        eventSourceUrl: page.eventSources[0].url,
        eventSourceCount: page.eventSources.length,
        graphNode: graphFacts(page.graphNodes.solo),
    };

    // ── the live frame patch: a node that fails while you watch ─────────
    frame(page, {
        seq: 2,
        run_id: RUN_ID,
        status: "failed",
        root_status: "failed",
        map_done: 0,
        map_children: 0,
        nodes: [
            snapshotNode("solo", "failed", "RuntimeError"),
            snapshotNode(HOSTILE_KEY, "failed", "KeyError"),
        ],
    });
    await settleAll();
    const liveForm = liveRetryForm(page, "solo");
    const hostileForm = liveRetryForm(page, HOSTILE_KEY);
    facts.frames = {
        errorCell: page.rows["solo"].querySelector("[data-wf-node-error]").textContent,
        chipClass: page.rows["solo"].querySelector("[data-wf-node-chip]").className,
        retryAction: liveForm.action,
        retryMethod: liveForm.method,
        retryConfirm: liveForm.getAttribute("data-confirm"),
        retryCsrf: field(liveForm, "csrf_token"),
        // The hostile key's row is the escaping law's own surface: patched at
        // all only because the selector escaped it.
        hostileErrorCell: page.rows[HOSTILE_KEY].querySelector("[data-wf-node-error]")
            .textContent,
        hostileRetryAction: hostileForm.action,
    };
    // The live form's own confirm guard (while it is still on the page).
    facts.liveFormConfirm = confirmGuard(page, liveForm);

    // ── a duplicate or older frame never overwrites a fresh one ────────
    for (const staleSeq of [2, 1]) {
        frame(page, {
            seq: staleSeq,
            run_id: RUN_ID,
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
        cursor: windowStub.__wfSeq,
        errorCell: page.rows["solo"].querySelector("[data-wf-node-error]").textContent,
        chipText: page.rows["solo"].querySelector("[data-wf-node-chip]").textContent,
    };

    // ── the unknown status falls back to the pending face ───────────────
    // A status this bundle's legend predates (a newer backend's enum value
    // mid-rolling-upgrade, or a foreign writer's row) must paint, never throw.
    frame(page, {
        seq: 3,
        run_id: RUN_ID,
        status: "running",
        root_status: "running",
        map_done: 0,
        map_children: 0,
        nodes: [
            snapshotNode("solo", "exploded status"),
            snapshotNode(HOSTILE_KEY, "failed", "KeyError"),
            snapshotNode("pruned", "failed", "RuntimeError"),
            snapshotNode("done", "succeeded"),
        ],
    });
    await settleAll();
    facts.unknownStatus = {
        chipClass: page.rows["solo"].querySelector("[data-wf-node-chip]").className,
        chipText: page.rows["solo"].querySelector("[data-wf-node-chip]").textContent,
        graphClass: page.graphNodes.solo.className,
    };
    // A row leaving failed loses the live affordance (the cell keeps the
    // server's own plain dash) and clears the Error cell.
    facts.frames.affordanceRemoved =
        page.actionsCells["solo"].textContent === "\u2014" &&
        page.actionsCells["solo"].querySelector('[data-wf-form="rerun-node"]') === null;
    facts.frames.errorCellCleared = page.rows["solo"].querySelector(
        "[data-wf-node-error]"
    ).textContent;

    // ── keyboard activation: Enter and Space open the panel, Tab does not ─
    let before = page.requests.length;
    const enter = fire(page.graphHost, "keydown", { key: "Enter", target: page.graphNodes.solo });
    await settleAll();
    const enterFacts = { prevented: enter.defaultPrevented, urls: requestsSince(page, before) };
    facts.panel = { failed: panelFacts(page) };

    before = page.requests.length;
    const space = fire(page.graphHost, "keydown", { key: " ", target: page.graphNodes.done });
    await settleAll();
    const spaceFacts = { prevented: space.defaultPrevented, urls: requestsSince(page, before) };
    facts.panel.succeeded = panelFacts(page);

    before = page.requests.length;
    const tab = fire(page.graphHost, "keydown", { key: "Tab", target: page.graphNodes.solo });
    await settleAll();
    facts.keyboard = {
        enter: enterFacts,
        space: spaceFacts,
        tab: { prevented: tab.defaultPrevented, urls: requestsSince(page, before) },
    };

    // ── the click listener, and the panel's pruned-capture arm ──────────
    before = page.requests.length;
    fire(page.graphHost, "click", { target: page.graphNodes.pruned });
    await settleAll();
    facts.panel.clickUrls = requestsSince(page, before);
    facts.panel.pruned = panelFacts(page);

    // ── one confirm per rerun on the page's own rerun form ──────────────
    facts.pageFormConfirm = confirmGuard(page, page.rerunForm);

    // ── the abandon door: a declined confirm never abandons ─────────────
    page.confirmAnswer = false;
    page.confirms.length = 0;
    let beforeAbandon = page.requests.length;
    const declinedAbandon = fire(page.abandonForm, "submit");
    const declinedAbandonMessages = page.confirms.slice();
    await settleAll();
    const declinedAbandonUrls = requestsSince(page, beforeAbandon);
    page.confirmAnswer = true;
    page.confirms.length = 0;
    beforeAbandon = page.requests.length;
    const acceptedAbandon = fire(page.abandonForm, "submit");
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
    fire(page.abandonForm, "submit");
    await settleAll();
    facts.abandon.noOpUrls = requestsSince(page, beforeNoOpAbandon);
    facts.abandon.noOpNote = note(page.abandonForm);
    fire(page.abandonForm, "submit");
    await settleAll();
    facts.abandon.refusedNote = note(page.abandonForm);

    // ── the resolve door: delivered, then the defined no-op ─────────────
    before = page.requests.length;
    fire(page.resolveForm, "submit");
    await settleAll();
    facts.resolve = {
        urls: requestsSince(page, before),
        fields: page.requests[before].fields,
        deliveredNote: note(page.resolveForm),
    };
    fire(page.resolveForm, "submit");
    await settleAll();
    facts.resolve.noOpNote = note(page.resolveForm);
    fire(page.resolveForm, "submit");
    await settleAll();
    facts.resolve.refusedNote = note(page.resolveForm);

    facts.markupWrites = markupWrites.slice();
    facts.mermaidMarkup = MERMAID_MARKUP;
    facts.hostile = { markup: HOSTILE_MARKUP, script: HOSTILE_SCRIPT };
    facts.walkNote = WALK_NOTE;
    return facts;
}

(async () => {
    report.result = await stage("page", pageScenario);
    process.stdout.write(JSON.stringify(report));
})();
