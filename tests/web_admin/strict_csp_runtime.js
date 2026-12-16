"use strict";

/*
 * Drives the admin UI's five CSP-critical scripts the way the page does, under
 * Node's literal `--disallow-code-generation-from-strings` ban: any `eval`,
 * `new Function`, or `new AsyncFunction` - the standard Alpine build's
 * evaluator, a reintroduced inline expression, a hand-rolled template compiler
 * - throws `EvalError` here, and the run fails.
 *
 * The harness reports observable facts (what the theme became, which prompts
 * were asked, which URLs were fetched, which directives resolved); the
 * assertions live in tests/web_admin/test_csp_runtime.py. Most scenarios use
 * small DOM doubles. The Fleet poll scenarios use the existing jsdom dependency
 * to exercise htmx's real request, swap, focus and failure behaviour instead.
 *
 * Usage:
 *   node --disallow-code-generation-from-strings strict_csp_runtime.js \
 *        <scenario> ['<payload-json>']
 *
 * When the payload argument is omitted, the JSON payload is read from stdin
 * so large rendered pages (such as a 200-row fleet table) never trip Linux's
 * 128 KiB per-argument MAX_ARG_STRLEN limit.
 *
 * Scenarios: chrome, alpine, realtime, workflows, fleet-poll,
 * htmx-poll-failure, jobs-poll-failure, no-config.
 */

const fs = require("fs");
const os = require("os");
const path = require("path");

const SCENARIO = process.argv[2];
const RAW_PAYLOAD =
    process.argv[3] !== undefined ? process.argv[3] : fs.readFileSync(0, "utf8");
const PAYLOAD = JSON.parse(RAW_PAYLOAD.trim() || "{}");
const STATIC_DIR = PAYLOAD.staticDir;

const report = { scenario: SCENARIO, errors: [] };

function stage(name, fn) {
    try {
        return fn();
    } catch (err) {
        // Reported, never swallowed: a stage that blew up is a finding, and
        // the Python side asserts this list is empty before anything else.
        report.errors.push({
            stage: name,
            name: err && err.name,
            message: err && err.message,
            stack: err && err.stack,
        });
        return null;
    }
}

function load(name) {
    // Classic scripts load synchronously from <script src>; require() executes
    // the same IIFE through Node's module loader, which builds no function
    // from a string (unlike `new Function(source)`, which the flag forbids).
    return require(path.join(STATIC_DIR, name));
}

function loadFresh(name) {
    const resolved = require.resolve(path.join(STATIC_DIR, name));
    delete require.cache[resolved];
    return require(resolved);
}

// ── the DOM surface the scripts touch ───────────────────────────────────

function makeElement(tag) {
    const classes = new Set();
    const attributes = {};
    const node = {
        tagName: String(tag).toUpperCase(),
        nodeType: 1,
        attributes,
        style: {},
        dataset: {},
        children: [],
        textContent: "",
        innerHTML: "",
        classList: {
            add(...names) {
                names.forEach((name) => classes.add(name));
            },
            remove(...names) {
                names.forEach((name) => classes.delete(name));
            },
            contains(name) {
                return classes.has(name);
            },
            toggle(name) {
                if (classes.has(name)) {
                    classes.delete(name);
                    return false;
                }
                classes.add(name);
                return true;
            },
        },
        setAttribute(name, value) {
            attributes[name] = String(value);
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
        appendChild(child) {
            node.children.push(child);
            return child;
        },
        insertBefore(child) {
            node.children.push(child);
            return child;
        },
        removeChild(child) {
            const index = node.children.indexOf(child);
            if (index >= 0) node.children.splice(index, 1);
            return child;
        },
        remove() {},
        focus() {},
        contains() {
            return false;
        },
        matches() {
            return false;
        },
        closest() {
            return null;
        },
        querySelector() {
            return null;
        },
        querySelectorAll() {
            return [];
        },
        addEventListener() {},
        removeEventListener() {},
        dispatchEvent() {
            return true;
        },
    };
    return node;
}

// Kept synchronous on purpose: the harness asserts what happened, it never
// waits. Elements the query helpers find are supplied by the scenario.
function makeDom(overrides) {
    const listeners = {};
    const documentElement = makeElement("html");
    const body = makeElement("body");
    const document = Object.assign(
        {
            readyState: "complete",
            visibilityState: "visible",
            documentElement,
            body,
            head: makeElement("head"),
            activeElement: body,
            currentScript: null,
            title: "TaskQ Admin",
            createElement: (tag) => makeElement(tag),
            createElementNS: (_namespace, tag) => makeElement(tag),
            createTextNode: (text) => ({ nodeType: 3, textContent: String(text) }),
            createDocumentFragment: () => makeElement("#fragment"),
            createComment: () => ({ nodeType: 8 }),
            getElementById: () => null,
            querySelector: () => null,
            querySelectorAll: () => [],
            addEventListener(name, handler) {
                (listeners[name] = listeners[name] || []).push(handler);
            },
            removeEventListener() {},
            dispatchEvent(event) {
                (listeners[event.type] || []).forEach((handler) => handler(event));
                return true;
            },
        },
        overrides || {}
    );
    return {
        document,
        documentElement,
        body,
        fire(name) {
            document.dispatchEvent({ type: name, target: document });
        },
    };
}

class MutationObserverStub {
    observe() {}
    disconnect() {}
    takeRecords() {
        return [];
    }
}

class ElementStub {}
class EventStub {
    constructor(type, options) {
        this.type = type;
        Object.assign(this, options || {});
    }
}

// The browser globals Alpine's DOM layer touches at load. Each is a bare
// stub: the harness proves the scripts compile and run no dynamic code, not
// that it ships a DOM.
function makeWindow(document, overrides) {
    const windowStub = {
        document,
        navigator: { userAgent: "node" },
        location: { href: "http://admin.test/", pathname: "/" },
        setTimeout,
        clearTimeout,
        requestAnimationFrame: (handler) => handler(),
        getComputedStyle: () => ({ getPropertyValue: () => "" }),
        MutationObserver: MutationObserverStub,
        Element: ElementStub,
        HTMLElement: ElementStub,
        SVGElement: ElementStub,
        Node: ElementStub,
        Event: EventStub,
        CustomEvent: EventStub,
        MutationEvent: EventStub,
        matchMedia: () => ({
            matches: false,
            addEventListener() {},
            addListener() {},
        }),
    };
    return Object.assign(windowStub, overrides || {});
}

// Node exposes some of these (navigator, performance) as read-only accessors,
// so each is installed through defineProperty rather than assignment.
function defineGlobal(name, value) {
    Object.defineProperty(global, name, {
        value,
        writable: true,
        configurable: true,
        enumerable: false,
    });
}

function installGlobals(dom, windowStub) {
    defineGlobal("window", windowStub);
    defineGlobal("document", dom.document);
    defineGlobal("MutationObserver", MutationObserverStub);
    defineGlobal("Element", ElementStub);
    defineGlobal("HTMLElement", ElementStub);
    defineGlobal("Node", ElementStub);
    defineGlobal("Event", EventStub);
    defineGlobal("CustomEvent", EventStub);
    defineGlobal("navigator", windowStub.navigator);
    defineGlobal("getComputedStyle", windowStub.getComputedStyle);
    defineGlobal("requestAnimationFrame", windowStub.requestAnimationFrame);
    defineGlobal("CSS", { escape: (value) => String(value) });
    defineGlobal("performance", { now: () => 0 });
}

// A recording EventSource: the URL a page opens is the observable fact.
function makeEventSourceClass(created) {
    return class EventSourceStub {
        constructor(url) {
            this.url = url;
            this.handlers = {};
            created.push(url);
        }
        addEventListener(name, handler) {
            this.handlers[name] = handler;
        }
        close() {}
    };
}

// Recording timers: the harness never waits, so an armed interval is proven by
// its delay and its callback run explicitly.
function stubIntervals() {
    const intervals = [];
    global.setInterval = (handler, ms) => {
        intervals.push({ handler, ms });
        return intervals.length;
    };
    global.clearInterval = () => {};
    return intervals;
}

function stubFetch(fetched) {
    global.fetch = (url) => {
        fetched.push(String(url));
        return Promise.resolve({
            status: 304,
            headers: { get: () => null },
            json: () => Promise.resolve(null),
        });
    };
}

// ── chrome.js: dark mode, icons, destructive-action confirms ────────────

function makeForm(classes, dataset, confirmLabel) {
    const classSet = new Set(classes || []);
    return {
        classList: { contains: (name) => classSet.has(name) },
        dataset: dataset || {},
        querySelector(selector) {
            if (selector !== "[data-confirm-label]" || !confirmLabel) return null;
            return { dataset: { confirmLabel } };
        },
    };
}

function chromeScenario() {
    // Lean no-codegen smoke check: the full chrome.js behavioral matrix lives
    // in test_chrome_js.py (also executed under --disallow-code-generation-from-strings).
    const toggle = makeElement("button");
    toggle.closest = (selector) => (selector === "[data-theme-toggle]" ? toggle : null);
    const dom = makeDom({
        readyState: "loading",
        querySelectorAll: (selector) => (selector === "[data-theme-toggle]" ? [toggle] : []),
    });
    const store = { theme: "dark" };
    const icons = [];
    const confirms = [];
    global.localStorage = store;
    const windowStub = makeWindow(dom.document, {
        confirm(message) {
            confirms.push(message);
            return false;
        },
        lucide: {
            createIcons() {
                icons.push("icons");
            },
        },
    });
    installGlobals(dom, windowStub);
    loadFresh("chrome.js");
    dom.fire("DOMContentLoaded");
    const darkBefore = dom.documentElement.classList.contains("dark");
    const pressedBefore = toggle.getAttribute("aria-pressed");
    dom.document.dispatchEvent({ type: "click", target: toggle });
    dom.fire("htmx:afterSwap");
    const submitEvent = {
        type: "submit",
        target: makeForm(["deregister-form"], { actor: "billing" }),
        defaultPrevented: false,
        preventDefault() {
            this.defaultPrevented = true;
        },
    };
    dom.document.dispatchEvent(submitEvent);
    return {
        darkBefore,
        pressedBefore,
        darkAfter: dom.documentElement.classList.contains("dark"),
        pressedAfter: toggle.getAttribute("aria-pressed"),
        stored: store.theme,
        icons: icons.length,
        confirmPrompt: confirms[0] || null,
        confirmPrevented: submitEvent.defaultPrevented,
    };
}

// ── alpine.min.js + admin.js: the jobs page's components ────────────────

function bootCspPage() {
    // The boot both admin.js scenarios share: the served page's config islands
    // feed the real admin.js, which registers its components against the real
    // CSP Alpine build. Alpine.start() runs off a microtask after load, exactly
    // as in a browser; draining here dispatches alpine:init. init() is NOT
    // called - each scenario arms the page the way its journey does.
    const microtasks = [];
    global.queueMicrotask = (handler) => microtasks.push(handler);
    const intervals = stubIntervals();
    const eventSources = [];
    global.EventSource = makeEventSourceClass(eventSources);
    global.FormData = class {
        *[Symbol.iterator]() {}
    };

    const islands = {
        "taskq-status-classes": { textContent: PAYLOAD.statusClasses },
    };
    // Each page renders the island it owns: /jobs its full job config,
    // /history the shared status-combobox config (never both).
    if (PAYLOAD.jobConfig) {
        islands["taskq-job-config"] = { textContent: PAYLOAD.jobConfig };
    }
    if (PAYLOAD.statusConfig) {
        islands["taskq-status-combobox-config"] = { textContent: PAYLOAD.statusConfig };
    }
    const dom = makeDom({ getElementById: (id) => islands[id] || null });
    installGlobals(dom, makeWindow(dom.document, { htmx: undefined }));

    load("admin.js");
    load("alpine.min.js");
    const Alpine = global.window.Alpine;
    global.Alpine = Alpine;
    const registrations = {};
    const register = Alpine.data.bind(Alpine);
    Alpine.data = (name, factory) => {
        registrations[name] = factory;
        return register(name, factory);
    };
    for (let drained = 0; microtasks.length; drained += 1) {
        if (drained > 10000) throw new Error("alpine:init never settled");
        microtasks.shift()();
    }

    const instances = {};
    Object.keys(registrations).forEach((name) => {
        instances[name] = registrations[name]();
    });
    return { dom, instances, registrations, intervals, eventSources };
}

function alpineScenario() {
    const { instances, registrations, intervals, eventSources } = bootCspPage();
    // The page's own transports are not the subject here; a refresh would only
    // add noise to the report.
    global.fetch = () => Promise.resolve({ text: () => Promise.resolve("") });

    // Every directive the served page carries, evaluated by the real CSP
    // evaluator: it resolves a dot path through the scopes and logs an error
    // (returning undefined) for anything it cannot interpret.
    const dataStack = [instances.statusCombobox];
    if (instances.jobsPage) dataStack.push(instances.jobsPage);
    // x-data's value resolves against the registered components (Alpine's own
    // x-data directive evaluates with exactly this kind of scope).
    const dataScope = Object.assign({}, registrations);
    const evaluationNode = Object.assign(makeElement("div"), { _x_dataStack: dataStack });
    // The CSP evaluator walks a dot path segment by segment; a path whose head
    // is not in scope throws rather than answering undefined. Either shape
    // means "this directive does not resolve", which is the finding.
    function evaluate(expression, extras) {
        try {
            return {
                ok: true,
                // dontAutoEvaluateFunctions is the library's own "resolve this
                // without invoking it": an event directive must be proven
                // resolvable to a callable, not fired against a synthetic
                // event during the sweep.
                value: Alpine.dontAutoEvaluateFunctions(() =>
                    Alpine.evaluate(evaluationNode, expression, extras || {})
                ),
            };
        } catch (err) {
            return { ok: false, error: String((err && err.message) || err) };
        }
    }
    function fire(expression, event) {
        // Alpine's own @event directive invokes the evaluator with the DOM
        // event in both scope and params. Drive the same path for the page's
        // interactive controls instead of calling their methods directly.
        return Alpine.evaluate(evaluationNode, expression, {
            scope: { $event: event },
            params: [event],
        });
    }
    const optionSamples = [
        ...instances.statusCombobox.statusOptions,
        ...instances.statusCombobox.visibleSelectedOptions,
    ];
    const unresolved = [];
    const handlersNotFunctions = [];
    let evaluated = 0;
    (PAYLOAD.directives || []).forEach((directive) => {
        const name = directive.name;
        const value = directive.value;
        if (!value) return; // a presence-only directive (x-cloak)
        if (name === "x-ref") {
            if (!/^[A-Za-z_$][\w$]*$/.test(value)) {
                unresolved.push({ name, value, reason: "x-ref is not a plain identifier" });
                return;
            }
            evaluated += 1;
            return;
        }
        if (name === "x-data") {
            const component = evaluate(value, { scope: dataScope });
            if (!component.ok || typeof component.value !== "function") {
                unresolved.push({ name, value, reason: "no registered component answers x-data" });
                return;
            }
            evaluated += 1;
            return;
        }
        if (name === "x-for") {
            const match = /^([A-Za-z_$][\w$]*) in ([\w$.]+)$/.exec(value);
            if (!match) {
                unresolved.push({ name, value, reason: "not a CSP iteration binding" });
                return;
            }
            const collection = evaluate(match[2]);
            if (!collection.ok || !Array.isArray(collection.value) || collection.value.length === 0) {
                unresolved.push({ name, value, reason: "the iterated collection did not resolve" });
                return;
            }
            evaluated += 1;
            return;
        }
        // An x-for body's expressions resolve against the current item, which
        // is only bound inside the iteration - evaluate them there, the way
        // Alpine does.
        let result = value.indexOf("option.") === 0 ? { ok: false } : evaluate(value, { scope: dataScope });
        if (!result.ok || result.value === undefined) {
            for (const option of optionSamples) {
                result = evaluate(value, { scope: { option } });
                if (result.ok && result.value !== undefined) break;
            }
        }
        if (!result.ok || result.value === undefined) {
            unresolved.push({
                name,
                value,
                reason: result.ok ? "resolved to undefined" : result.error,
            });
            return;
        }
        result = result.value;
        if ((name.charAt(0) === "@" || name.indexOf("x-on") === 0) && typeof result !== "function") {
            handlersNotFunctions.push({ name, value, type: typeof result });
        }
        evaluated += 1;
    });

    const page = instances.jobsPage;
    const combobox = instances.statusCombobox;
    // The jobs-only controls, reported only where the component registered:
    // /history renders no job config and must not register jobsPage.
    const pageReport = page ? {
        tabBefore: page.tab,
        isLiveTabBefore: page.isLiveTab,
        liveTabClassWhileLive: page.liveTabClass,
        rangeText: page.rangeText,
    } : null;
    if (page) {
        fire("switchToArchived", { type: "click" });
        pageReport.tabAfterArchive = page.tab;
        pageReport.isLiveTabAfterArchive = page.isLiveTab;
        pageReport.archivedTabClass = page.archivedTabClass;
        fire("switchToLive", { type: "click" });
        pageReport.tabAfterLive = page.tab;
        pageReport.liveLabelWhileLive = page.liveLabelText;
        pageReport.liveToggleClassWhileLive = page.liveToggleClass;
        pageReport.eventSources = eventSources.slice();
        pageReport.intervalDelays = intervals.map((entry) => entry.ms);
        fire("toggleLive", { type: "click" });
        pageReport.pausedLabel = page.liveLabelText;
        pageReport.isPaused = page.isPaused;
        pageReport.liveInputWhilePaused = page.liveInputValue;
    }

    const selection = {
        allStatuses: combobox.allStatuses.slice(),
        displayBefore: combobox.displayText,
        showSelectedChipsBefore: combobox.showSelectedChips,
        visibleChipCountBefore: combobox.visibleSelectedOptions.length,
        showOverflowBadgeBefore: combobox.showOverflowBadge,
        overflowBadgeTextBefore: combobox.overflowBadgeText,
    };
    // The served page seeds the filter with the statuses the operator's query
    // selected, so start the selection from a known empty state before
    // toggling. Pick "succeeded" before "failed" so operator pick order
    // differs from server order.
    combobox.selectNone();
    fire("toggleFromEvent", { currentTarget: { value: "succeeded" } });
    fire("toggleFromEvent", { currentTarget: { value: "failed" } });
    selection.selectedAfterAdd = combobox.selected.slice();
    selection.displayAfterAdd = combobox.displayText;
    selection.optionsSelected = combobox.statusOptions
        .filter((option) => option.selected)
        .map((option) => option.name);
    selection.chipLabels = combobox.visibleSelectedOptions.map((option) => option.removeLabel);
    fire("removeFromEvent", { currentTarget: { dataset: { status: "failed" } } });
    selection.selectedAfterRemove = combobox.selected.slice();
    selection.displayAfterRemove = combobox.displayText;
    combobox.selectAll();
    selection.allText = combobox.displayText;
    selection.allCount = combobox.selected.length;
    selection.allSelected = combobox.selected.slice();
    combobox.selectActive();
    selection.activeCount = combobox.selected.length;
    selection.activeText = combobox.displayText;
    combobox.selectTerminal();
    selection.terminalCount = combobox.selected.length;
    selection.terminalText = combobox.displayText;
    combobox.selectNone();
    selection.noneText = combobox.displayText;
    selection.showSelectedChipsAfterNone = combobox.showSelectedChips;
    selection.submittedAfterNone = combobox.submittedOptions.map(function (option) {
        return option.name;
    });

    // The directive sweep above proves closeOnEscape resolves through the CSP
    // evaluator. Exercise its behaviour against the public $refs component
    // contract, without reaching into Alpine's private ref cache.
    const focusTrail = [];
    combobox.$refs = { trigger: { focus() { focusTrail.push("trigger"); } } };
    combobox.open = true;
    combobox.closeOnEscape();
    const escape = { openAfter: combobox.open, focusAfterOpen: focusTrail.slice() };
    focusTrail.length = 0;
    combobox.closeOnEscape();
    escape.focusAfterClosed = focusTrail.slice();

    return {
        version: Alpine.version,
        components: Object.keys(registrations),
        directives: { evaluated, unresolved, handlersNotFunctions },
        page: pageReport,
        selection,
        escape,
    };
}

// ── realtime.js: the job page's progress driver ─────────────────────────

function realtimeScenario() {
    function boot(mode) {
        const badge = makeElement("span");
        badge.setAttribute("data-mode", mode);
        const section = makeElement("div");
        section.setAttribute("data-job-id", PAYLOAD.jobId);
        section.setAttribute("data-progress-seq", "2");
        section.setAttribute("data-progress-state", "{}");
        const islands = { "taskq-job-detail-config": { textContent: PAYLOAD.configIsland } };
        const dom = makeDom({
            getElementById: (id) => {
                if (islands[id]) return islands[id];
                if (id === "progress-section") return section;
                return null;
            },
            querySelector: (selector) => (selector === ".taskq-badge" ? badge : null),
        });
        const intervals = stubIntervals();
        const fetches = [];
        stubFetch(fetches);
        const eventSources = [];
        const EventSourceStub = makeEventSourceClass(eventSources);
        global.EventSource = EventSourceStub;
        installGlobals(dom, makeWindow(dom.document, { EventSource: EventSourceStub }));
        loadFresh("realtime.js");
        dom.fire("DOMContentLoaded");
        return { badge, intervals, fetches, eventSources };
    }

    // polling mode: the island's cadence arms the poll and the first tick
    // addresses the job with the island's prefix.
    const polling = boot("polling");
    const poll = polling.intervals.find((entry) => entry.ms === PAYLOAD.pollIntervalMs);
    if (poll) poll.handler();
    // realtime mode: the same island supplies the stream URL.
    const realtime = boot("realtime");
    return {
        polling: {
            intervalDelays: polling.intervals.map((entry) => entry.ms),
            fetches: polling.fetches,
            badgeMode: polling.badge.getAttribute("data-mode"),
        },
        realtime: {
            eventSources: realtime.eventSources,
            badgeMode: realtime.badge.getAttribute("data-mode"),
        },
    };
}

// ── workflows.js: the run page's live machinery ─────────────────────────

function workflowsScenario() {
    const bootIsland = PAYLOAD.bootIsland;
    const bootEl = { textContent: bootIsland };
    const graphHost = makeElement("div");
    const statusIsland = { textContent: PAYLOAD.statusClasses };
    const streamState = makeElement("span");
    const derived = makeElement("span");
    const dom = makeDom({
        getElementById: (id) => {
            if (id === "wf-boot") return bootEl;
            if (id === "wf-graph-host") return graphHost;
            if (id === "taskq-status-classes") return statusIsland;
            return null;
        },
        querySelector: (selector) => {
            if (selector === '[data-wf="stream-state"]') return streamState;
            if (selector === '[data-wf="derived-status"]') return derived;
            return null;
        },
    });
    const eventSources = [];
    const EventSourceStub = makeEventSourceClass(eventSources);
    global.EventSource = EventSourceStub;
    installGlobals(dom, makeWindow(dom.document, { EventSource: EventSourceStub, __wfSeq: 0 }));
    loadFresh("workflows.js");
    return {
        boot: JSON.parse(bootIsland),
        eventSources,
        streamState: streamState.getAttribute("data-stream-state"),
        streamText: streamState.textContent,
    };
}

// ── htmx: focus survives the Fleet console's own outerHTML swap ─────────

function fleetPollScenario() {
    const { JSDOM } = require("jsdom");
    const dom = new JSDOM(PAYLOAD.html, {
        url: "http://admin.test/",
        pretendToBeVisual: true,
        runScripts: "outside-only",
    });
    const domWindow = dom.window;
    // The swap API is under test, not htmx's XPath-based boot processing.
    // Keep that separate subsystem out of this jsdom-only scenario.
    domWindow.document.evaluate = () => ({ iterateNext: () => null });
    domWindow.XPathEvaluator = class {
        createExpression() {
            return { evaluate: () => ({ iterateNext: () => null }) };
        }
    };
    // Execute in the browser's own global scope: CommonJS wraps the htmx
    // IIFE instead of publishing window.htmx. This scenario checks DOM swap
    // behaviour, not the no-codegen policy asserted by the other scenarios.
    domWindow.eval(fs.readFileSync(path.join(STATIC_DIR, "htmx.min.js"), "utf8"));
    const htmx = domWindow.htmx;
    const details = domWindow.document.querySelector("details");
    if (details) details.open = true;
    const scroll = domWindow.document.getElementById("fleet-queue-scroll");
    if (scroll) {
        scroll.scrollLeft = 40;
    }
    const focusTargetId = PAYLOAD.focusTargetId || "fleet-queue-scroll";
    const focusTarget = domWindow.document.getElementById(focusTargetId);
    if (focusTarget) {
        focusTarget.focus();
    }
    const focusedBefore = domWindow.document.activeElement.id;
    const truncationStateBefore = domWindow.document
        .getElementById("fleet-queue-truncation-state")
        ?.getAttribute("data-truncated");
    htmx.swap(
        "#fleet-body",
        PAYLOAD.refreshed,
        { swapStyle: "outerHTML" },
        { select: "#fleet-body" }
    );
    const sameFocusNodeAfter =
        focusTarget !== null && domWindow.document.activeElement === focusTarget;
    const truncationStateAfter = domWindow.document
        .getElementById("fleet-queue-truncation-state")
        ?.getAttribute("data-truncated");
    let truncationStateAfterSecond = null;
    if (PAYLOAD.refreshedSecond) {
        htmx.swap(
            "#fleet-body",
            PAYLOAD.refreshedSecond,
            { swapStyle: "outerHTML" },
            { select: "#fleet-body" }
        );
        truncationStateAfterSecond = domWindow.document
            .getElementById("fleet-queue-truncation-state")
            ?.getAttribute("data-truncated");
    }
    const firstFailedCell = domWindow.document.querySelector("details tbody tr td:nth-child(2)");
    const firstPendingCell = domWindow.document.querySelector(
        "#fleet-queue-scroll tbody tr td:nth-child(2)"
    );
    return {
        scrollPresent: scroll !== null,
        scrollTabIndex: scroll ? scroll.getAttribute("tabindex") : null,
        focusedBefore,
        focusedAfter: domWindow.document.activeElement.id,
        sameFocusNodeAfter,
        activeTagAfter: domWindow.document.activeElement.tagName,
        detailsOpenAfter: details ? domWindow.document.querySelector("details").open : null,
        firstFailedAfter: firstFailedCell ? firstFailedCell.textContent.trim() : null,
        firstPendingAfter: firstPendingCell ? firstPendingCell.textContent.trim() : null,
        scrollLeftAfter: domWindow.document.getElementById("fleet-queue-scroll").scrollLeft,
        bodyPresent: domWindow.document.getElementById("fleet-body") !== null,
        truncationStateBefore,
        truncationStateAfter,
        truncationStateAfterSecond,
    };
}

// ── htmx: a timed-out poll degrades visibly instead of silently ─────────

async function htmxPollFailureScenario() {
    const { JSDOM } = require("jsdom");
    const dom = new JSDOM(PAYLOAD.html, {
        url: "http://admin.test/",
        pretendToBeVisual: true,
        runScripts: "outside-only",
    });
    const domWindow = dom.window;
    // htmx's history bookkeeping and chrome.js's system-theme check are the
    // surrounding subsystems, not the failure path under test.
    domWindow.document.evaluate = () => ({ iterateNext: () => null });
    domWindow.XPathEvaluator = class {
        createExpression() {
            return { evaluate: () => ({ iterateNext: () => null }) };
        }
    };
    domWindow.matchMedia = () => ({ matches: false, addEventListener() {}, addListener() {} });
    // Execute the shipped scripts through Node's module loader, which the
    // code-generation ban covers, while binding their browser globals to the
    // real jsdom window whose events and swaps this scenario drives.
    const browserGlobals = [
        "window", "document", "navigator", "location", "history", "CustomEvent",
        "Node", "Element", "HTMLElement", "SVGElement", "MutationObserver",
        "getComputedStyle", "requestAnimationFrame", "XPathEvaluator", "Document",
        "DocumentFragment", "DOMParser", "FormData", "Blob", "File",
        "HTMLAnchorElement", "HTMLFormElement", "HTMLInputElement", "HTMLSelectElement",
        "ShadowRoot", "IntersectionObserver", "CSS",
    ];
    for (const name of browserGlobals) defineGlobal(name, domWindow[name]);
    // The vendored browser script has no CommonJS export. A temporary wrapper
    // lets Node's ordinary loader expose the same htmx object under the ban.
    const htmxWrapperDir = fs.mkdtempSync(path.join(os.tmpdir(), "taskq-htmx-"));
    process.once("exit", () => fs.rmSync(htmxWrapperDir, { recursive: true, force: true }));
    const htmxWrapper = path.join(htmxWrapperDir, "htmx.cjs");
    fs.writeFileSync(
        htmxWrapper,
        fs.readFileSync(path.join(STATIC_DIR, "htmx.min.js"), "utf8")
            + "\nmodule.exports = htmx;\n"
    );
    domWindow.htmx = require(htmxWrapper);
    require(path.join(STATIC_DIR, "chrome.js"));
    // JSDOM parses synchronously to readyState === "interactive" before the
    // scripts are required; firing DOMContentLoaded boots htmx (reading
    // <meta name="htmx-config">) and chrome.js just as a browser does.
    domWindow.document.dispatchEvent(new domWindow.Event("DOMContentLoaded"));

    // The network is the one boundary doubled here: every answer below is a
    // body the real admin route served, replayed at the transport htmx uses.
    const pending = [];
    domWindow.XMLHttpRequest = class {
        constructor() {
            this.upload = { addEventListener() {} };
            this.status = 0;
            this.response = null;
            this.responseText = "";
            this.timeout = 0;
            this.withCredentials = false;
        }
        open(method, url) {
            this.method = method;
            this.url = url;
        }
        overrideMimeType() {}
        setRequestHeader() {}
        getAllResponseHeaders() {
            return "";
        }
        getResponseHeader() {
            return null;
        }
        addEventListener() {}
        abort() {}
        send() {
            pending.push(this);
        }
    };

    defineGlobal("XMLHttpRequest", domWindow.XMLHttpRequest);

    function answer(xhr, status, body) {
        xhr.status = status;
        xhr.response = body;
        xhr.responseText = body;
        xhr.onload();
    }

    function loseConnection(xhr) {
        xhr.onerror();
    }

    function timeOut(xhr) {
        xhr.ontimeout();
    }

    // The page's own poll wiring: the element carrying hx-get names the URL,
    // target, swap style and select the served template actually polls with,
    // so every surface's scenario drives the wiring its page rendered.
    const polled = domWindow.document.querySelector("[hx-get]");
    if (!polled) {
        throw new Error("the served page carries no hx-get poll to drive");
    }
    if (!PAYLOAD.watchedCellSelector) {
        throw new Error("the payload must name the data cell the poll must keep readable");
    }
    const watchedCellSelector = PAYLOAD.watchedCellSelector;
    const pollUrl = polled.getAttribute("hx-get");
    const pollTarget = polled.getAttribute("hx-target");
    const pollSelect = polled.getAttribute("hx-select");
    const pollSwap = polled.getAttribute("hx-swap");
    if (!pollSwap) {
        throw new Error("the polled element carries no hx-swap style to drive");
    }
    const bodyId = pollTarget.replace("#", "");

    const poll = () =>
        domWindow.htmx.ajax("GET", pollUrl, {
            target: pollTarget,
            swap: pollSwap,
            select: pollSelect,
        });
    const cellText = (selector) => {
        const cell = domWindow.document.querySelector(selector);
        return cell ? cell.textContent.trim() : null;
    };
    const watchedCell = () => cellText(watchedCellSelector);
    const notice = () => domWindow.document.getElementById("taskq-poll-degradation");

    const before = {
        bodyPresent: domWindow.document.getElementById(bodyId) !== null,
        noticePresent: notice() !== null,
        watchedCell: watchedCell(),
    };

    const failed = poll();
    answer(pending[0], 503, PAYLOAD.timeoutPage);
    await failed;
    const alert = notice();
    const afterFailure = {
        bodyPresent: domWindow.document.getElementById(bodyId) !== null,
        noticePresent: alert !== null,
        noticeRole: alert ? alert.getAttribute("role") : null,
        noticeText: alert ? alert.textContent.trim() : null,
        noticeIsFirstChild:
            (domWindow.document.querySelector("main") || {}).firstElementChild === alert,
        watchedCell: watchedCell(),
        // The 503 body is a full error page; htmx must not have swapped it in
        // as page content (the notice never repeats the error page's wording).
        pageCarriesErrorPage: (domWindow.document.body.textContent || "").includes(
            "The database query timed out"
        ),
    };

    const lost = poll();
    loseConnection(pending[1]);
    await lost.catch(() => {
        // htmx rejects ajax() after publishing sendError; the event's visible
        // effect below, not that transport rejection, is the contract here.
    });
    const afterNetworkFailure = {
        bodyPresent: domWindow.document.getElementById(bodyId) !== null,
        noticeText: notice() ? notice().textContent.trim() : null,
        watchedCell: watchedCell(),
    };

    const timedOut = poll();
    const xhrTimeout = pending[2].timeout;
    timeOut(pending[2]);
    await timedOut.catch(() => {
        // htmx rejects ajax() after publishing htmx:timeout.
    });
    const afterTimeout = {
        bodyPresent: domWindow.document.getElementById(bodyId) !== null,
        noticeText: notice() ? notice().textContent.trim() : null,
        watchedCell: watchedCell(),
    };

    const recovered = poll();
    answer(pending[3], 200, PAYLOAD.refreshed);
    await recovered;
    const afterSwap = {
        bodyPresent: domWindow.document.getElementById(bodyId) !== null,
        noticePresent: notice() !== null,
        watchedCell: watchedCell(),
    };

    // A swapped fragment re-arms its own htmx poll (that is what the live
    // page does), so the window's timers must go with the scenario or the
    // process never exits.
    dom.window.close();
    return { before, xhrTimeout, afterFailure, afterNetworkFailure, afterTimeout, afterSwap };
}

// ── admin.js: the page that carries no config island ────────────────────

function noConfigScenario() {
    // Both admin.js pages render exactly one config island. A page that
    // rendered neither is broken: the load must throw naming what is missing
    // rather than register components on defaults that hide the fault.
    const islands = { "taskq-status-classes": { textContent: PAYLOAD.statusClasses } };
    const dom = makeDom({ getElementById: (id) => islands[id] || null });
    installGlobals(dom, makeWindow(dom.document, { htmx: undefined }));
    let thrown = null;
    try {
        loadFresh("admin.js");
    } catch (err) {
        thrown = String((err && err.message) || err);
    }
    return { thrown };
}

// ── admin.js: the jobs page's live poll meets a timed-out read ──────────

async function jobsPollFailureScenario() {
    // The jobs page's poll is admin.js's own fetch loop, not htmx's. The boot
    // is the served page's config islands through the real CSP build, with
    // the DOM doubles the poll's refresh path touches: the filters form the
    // poll serializes, the container the fragment replaces, and the fragment
    // element the server's swapped table carries.
    const { instances, intervals, eventSources } = bootCspPage();
    const page = instances.jobsPage;
    if (!page) throw new Error("the jobs page must register the jobsPage component");

    const container = makeElement("div");
    container.id = "job-table-container";
    const form = makeElement("form");
    form.id = "job-filters";
    const main = makeElement("main");
    main.insertBefore = (child) => {
        main.children.unshift(child);
        child.parentNode = main;
        return child;
    };
    main.removeChild = (child) => {
        const index = main.children.indexOf(child);
        if (index >= 0) main.children.splice(index, 1);
        child.parentNode = null;
        return child;
    };
    // The swapped fragment, as the server rendered it: its root carries the
    // filtered total the component re-reads (the payload names the values so
    // the double cannot drift from the served attrs).
    const fragment = makeElement("div");
    fragment.id = "job-table-container";
    fragment.outerHTML = PAYLOAD.refreshed;
    fragment.getAttribute = (name) => PAYLOAD.fragmentAttrs[name] ?? null;

    const dom = makeDom({
        getElementById: (id) => {
            if (id === "job-table-container") return container;
            if (id === "job-filters") return form;
            if (id === "taskq-poll-degradation") {
                return main.children.find((child) => child.id === id) || null;
            }
            return null;
        },
        querySelector: (selector) => selector === "main" ? main : null,
        createElement: (tag) => {
            const el = makeElement(tag);
            el.querySelector = (selector) =>
                selector === "#job-table-container" ? fragment : null;
            return el;
        },
    });
    installGlobals(dom, makeWindow(dom.document, { htmx: undefined }));
    loadFresh("chrome.js");

    page.init();
    const pollHandler = intervals[0] ? intervals[0].handler : null;
    if (!pollHandler) throw new Error("the live page armed no poll interval");

    const settle = () => new Promise((resolve) => setTimeout(resolve, 0));
    const fetched = [];
    const answer = (status, body) => {
        fetched.push(status);
        return Promise.resolve({
            status,
            headers: { get: () => null },
            text: () => Promise.resolve(body || ""),
        });
    };

    const rangeBefore = page.rangeText;
    // An operator's failed HTMX navigation uses the shared chrome alert. The
    // fetch poll's recovery must clear that alert as well as its own.
    dom.document.dispatchEvent({
        type: "htmx:responseError",
        detail: { xhr: { status: 503 } },
    });
    const sharedNotice = () => main.children.find(
        (child) => child.id === "taskq-poll-degradation"
    ) || null;
    global.fetch = () => answer(503, PAYLOAD.timeoutPage);
    pollHandler();
    await settle();
    const afterFailure = {
        pollError: page.pollError,
        rangeText: page.rangeText,
        hasPollError: page.hasPollError,
        sharedNoticePresent: sharedNotice() !== null,
        containerSwapped: container.outerHTML === PAYLOAD.refreshed,
    };

    global.fetch = () => answer(200, PAYLOAD.refreshed);
    pollHandler();
    await settle();
    const afterRecovery = {
        pollError: page.pollError,
        hasPollError: page.hasPollError,
        rangeText: page.rangeText,
        totalCount: page.totalCount,
        totalCountCapped: page.totalCountCapped,
        sharedNoticePresent: sharedNotice() !== null,
        containerSwapped: container.outerHTML === PAYLOAD.refreshed,
    };

    return {
        eventSources,
        rangeBefore,
        afterFailure,
        afterRecovery,
        fetchedStatuses: fetched,
    };
}

const scenarios = {
    chrome: chromeScenario,
    alpine: alpineScenario,
    realtime: realtimeScenario,
    workflows: workflowsScenario,
    "fleet-poll": fleetPollScenario,
    "htmx-poll-failure": htmxPollFailureScenario,
    "jobs-poll-failure": jobsPollFailureScenario,
    "no-config": noConfigScenario,
};

const scenario = scenarios[SCENARIO];
if (!scenario) {
    throw new Error(`unknown scenario ${JSON.stringify(SCENARIO)}`);
}

function emit(result) {
    report.result = result;
    process.stdout.write(JSON.stringify(report));
}

const outcome = stage(SCENARIO, scenario);
if (outcome && typeof outcome.then === "function") {
    // An async scenario reports its rejection rather than leaving an unhandled
    // one: the Python side asserts the errors list before any other fact.
    outcome.then(emit, (err) => {
        report.errors.push({
            stage: SCENARIO,
            name: err && err.name,
            message: err && err.message,
            stack: err && err.stack,
        });
        emit(null);
    });
} else {
    emit(outcome);
}
