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
 * assertions live in tests/web_admin/test_csp_runtime.py. Only the DOM is
 * stubbed: loading a DOM implementation would mean a new dependency, and the
 * behaviours under proof are the scripts' own.
 *
 * Usage:
 *   node --disallow-code-generation-from-strings strict_csp_runtime.js \
 *        <scenario> '<payload-json>'
 *
 * Scenarios: chrome, alpine, realtime, workflows.
 */

const path = require("path");

const SCENARIO = process.argv[2];
const PAYLOAD = JSON.parse(process.argv[3] || "{}");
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
    function boot(options) {
        // chrome.js loads from <head> while the document is still parsing,
        // so its icon boot waits for DOMContentLoaded - the path a page takes.
        const dom = makeDom({ readyState: "loading" });
        const store = { theme: options.theme };
        const icons = [];
        const confirms = [];
        const answers = { accept: false };
        if (options.blocked) {
            global.localStorage = {
                get theme() {
                    throw new Error("storage disabled");
                },
                set theme(_value) {
                    throw new Error("storage disabled");
                },
            };
        } else {
            global.localStorage = store;
        }
        const windowStub = makeWindow(dom.document, {
            matchMedia: (query) => ({
                matches: Boolean(options.systemDark) && query === "(prefers-color-scheme: dark)",
                addEventListener() {},
                addListener() {},
            }),
            confirm(message) {
                confirms.push(message);
                return answers.accept;
            },
        });
        installGlobals(dom, windowStub);
        loadFresh("chrome.js");
        return { dom, store, icons, confirms, answers, window: windowStub };
    }

    const report = {};
    const prePaint = {
        systemDarkNoPreference: { systemDark: true },
        systemLightNoPreference: { systemDark: false },
        storedDarkSystemLight: { theme: "dark", systemDark: false },
        storedLightSystemDark: { theme: "light", systemDark: true },
    };
    report.prePaint = {};
    Object.keys(prePaint).forEach((name) => {
        const env = boot(prePaint[name]);
        report.prePaint[name] = env.dom.documentElement.classList.contains("dark");
    });

    const toggleEnv = boot({ theme: "dark", systemDark: false });
    report.toggle = { darkBefore: toggleEnv.dom.documentElement.classList.contains("dark") };
    const toggle = {
        closest: (selector) => (selector === "[data-theme-toggle]" ? toggle : null),
    };
    toggleEnv.dom.document.dispatchEvent({ type: "click", target: toggle });
    report.toggle.darkAfter = toggleEnv.dom.documentElement.classList.contains("dark");
    report.toggle.stored = toggleEnv.store.theme;

    const blockedEnv = boot({ theme: "light", systemDark: false, blocked: true });
    blockedEnv.dom.document.dispatchEvent({ type: "click", target: toggle });
    report.blockedStorage = {
        darkAfter: blockedEnv.dom.documentElement.classList.contains("dark"),
    };

    const iconsEnv = boot({ theme: "light", systemDark: false });
    iconsEnv.window.lucide = {
        createIcons() {
            iconsEnv.icons.push("icons");
        },
    };
    iconsEnv.dom.fire("DOMContentLoaded");
    iconsEnv.dom.fire("htmx:afterSwap");
    report.icons = iconsEnv.icons.length;

    const confirmCases = [
        {
            name: "deregister",
            form: makeForm(["deregister-form"], { actor: "billing" }),
            prompt: "Deregister billing?",
        },
        {
            name: "rate-limit-reset",
            form: makeForm(["reset-form"], { bucketName: "emails" }),
            prompt: "Reset rate limit bucket 'emails' to full capacity?",
        },
        {
            name: "job-cancel",
            form: makeForm(["inline"], {}, "Cancel job 123?"),
            prompt: "Cancel job 123?",
        },
    ];
    report.confirms = [];
    confirmCases.forEach((testCase) => {
        const env = boot({ theme: "light", systemDark: false });
        const event = {
            type: "submit",
            target: testCase.form,
            defaultPrevented: false,
            preventDefault() {
                this.defaultPrevented = true;
            },
        };
        env.dom.document.dispatchEvent(event);
        report.confirms.push({
            name: testCase.name,
            prompt: env.confirms.length ? env.confirms[0] : null,
            prevented: event.defaultPrevented,
        });
    });
    const untouchedEnv = boot({ theme: "light", systemDark: false });
    const untouchedEvent = {
        type: "submit",
        target: makeForm(["m-0"], {}),
        defaultPrevented: false,
        preventDefault() {
            this.defaultPrevented = true;
        },
    };
    untouchedEnv.dom.document.dispatchEvent(untouchedEvent);
    report.unrelatedForm = {
        prompts: untouchedEnv.confirms.length,
        prevented: untouchedEvent.defaultPrevented,
    };
    return report;
}

// ── alpine.min.js + admin.js: the jobs page's components ────────────────

function alpineScenario() {
    const microtasks = [];
    global.queueMicrotask = (handler) => microtasks.push(handler);
    const intervals = stubIntervals();
    const eventSources = [];
    const EventSourceStub = makeEventSourceClass(eventSources);
    global.EventSource = EventSourceStub;
    global.FormData = class {
        *[Symbol.iterator]() {}
    };
    // The page's own transports are not the subject here; a refresh would only
    // add noise to the report.
    global.fetch = () => Promise.resolve({ text: () => Promise.resolve("") });

    const islands = {
        "taskq-status-classes": { textContent: PAYLOAD.statusClasses },
        "taskq-job-config": { textContent: PAYLOAD.jobConfig },
    };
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
    // Alpine.start() runs off a microtask after load, exactly as in a browser;
    // draining here dispatches alpine:init, where admin.js registers its
    // components against the real library.
    for (let drained = 0; microtasks.length; drained += 1) {
        if (drained > 10000) throw new Error("alpine:init never settled");
        microtasks.shift()();
    }

    const instances = {};
    Object.keys(registrations).forEach((name) => {
        instances[name] = registrations[name]();
    });

    // Every directive the served page carries, evaluated by the real CSP
    // evaluator: it resolves a dot path through the scopes and logs an error
    // (returning undefined) for anything it cannot interpret.
    const dataStack = [instances.statusCombobox, instances.jobsPage];
    // x-data's value resolves against the registered components (Alpine's own
    // x-data directive evaluates with exactly this kind of scope).
    const dataScope = Object.assign({}, registrations);
    const evaluationNode = { nodeType: 1, _x_dataStack: dataStack };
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
        ...instances.statusCombobox.selectedOptions,
    ];
    const unresolved = [];
    const handlersNotFunctions = [];
    let evaluated = 0;
    (PAYLOAD.directives || []).forEach((directive) => {
        const name = directive.name;
        const value = directive.value;
        if (!value) return; // a presence-only directive (x-cloak)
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
    const pageReport = {
        tabBefore: page.tab,
        isLiveTabBefore: page.isLiveTab,
        liveTabClassWhileLive: page.liveTabClass,
        rangeText: page.rangeText,
    };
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

    const selection = {
        displayBefore: combobox.displayText,
        showSelectedChipsBefore: combobox.showSelectedChips,
        showOverflowBadgeBefore: combobox.showOverflowBadge,
    };
    // The served /jobs page seeds the filter with every status, so start the
    // selection from a known empty state before toggling.
    combobox.selectNone();
    fire("toggleFromEvent", { currentTarget: { value: "failed" } });
    fire("toggleFromEvent", { currentTarget: { value: "succeeded" } });
    selection.selectedAfterAdd = combobox.selected.slice();
    selection.displayAfterAdd = combobox.displayText;
    selection.optionsSelected = combobox.statusOptions
        .filter((option) => option.selected)
        .map((option) => option.name);
    selection.chipLabels = combobox.selectedOptions.map((option) => option.removeLabel);
    fire("removeFromEvent", { currentTarget: { dataset: { status: "failed" } } });
    selection.selectedAfterRemove = combobox.selected.slice();
    selection.displayAfterRemove = combobox.displayText;
    combobox.selectAll();
    selection.allText = combobox.displayText;
    selection.allCount = combobox.selected.length;
    combobox.selectActive();
    selection.activeText = combobox.displayText;
    combobox.selectTerminal();
    selection.terminalText = combobox.displayText;
    combobox.selectNone();
    selection.noneText = combobox.displayText;
    selection.showSelectedChipsAfterNone = combobox.showSelectedChips;

    return {
        version: Alpine.version,
        components: Object.keys(registrations),
        directives: { evaluated, unresolved, handlersNotFunctions },
        page: pageReport,
        selection,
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

const scenarios = {
    chrome: chromeScenario,
    alpine: alpineScenario,
    realtime: realtimeScenario,
    workflows: workflowsScenario,
};

const scenario = scenarios[SCENARIO];
if (!scenario) {
    throw new Error(`unknown scenario ${JSON.stringify(SCENARIO)}`);
}
report.result = stage(SCENARIO, scenario);
process.stdout.write(JSON.stringify(report));
