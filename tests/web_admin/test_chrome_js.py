"""Behavioural tests for the admin chrome script (``static/chrome.js``).

The script is driven under Node with the browser surface it touches
stubbed (``document``, ``localStorage``, ``matchMedia``, ``window.confirm``,
Lucide), so the assertions are on what the page does — the theme it applies
before first paint, what the toggle persists, which icons it creates, and
which forms it confirms — not on the source text. Node is the repository's
only JS runtime; the module skips where it is absent on a developer machine
and fails in CI, where the workflow installs it.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

pytestmark = [pytest.mark.fastapi]

CHROME_JS = Path(__file__).resolve().parents[2] / "src" / "taskq" / "web" / "static" / "chrome.js"

requires_node = pytest.mark.skipif(
    shutil.which("node") is None and not os.environ.get("CI"),
    reason="chrome.js behaviour is driven under Node",
)


_HARNESS = r"""
const scriptPath = process.argv[process.argv.length - 2];
const scenario = process.argv[process.argv.length - 1];

const log = [];
const listeners = {};

function makeClassList(names) {
    const set = new Set(names || []);
    return {
        add(...values) { values.forEach((value) => set.add(value)); },
        remove(...values) { values.forEach((value) => set.delete(value)); },
        contains(value) { return set.has(value); },
        toggle(value) {
            const on = !set.has(value);
            if (on) set.add(value); else set.delete(value);
            return on;
        },
    };
}

const storage = { theme: global.__storedTheme };
delete global.__storedTheme;
if (scenario.includes("storage-blocked")) {
    // A browser with storage disabled: every access throws.
    global.localStorage = {
        get theme() { throw new Error("storage disabled"); },
        set theme(value) { throw new Error("storage disabled"); },
    };
} else {
    global.localStorage = storage;
}
const documentElement = { classList: makeClassList() };

// ── a minimal document body ─────────────────────────────────────────────
//
// chrome.js owns the page's degradation notice: an htmx refresh that fails
// (a 5xx such as the admin's timed-out-read 503, or no answer at all) is not
// swapped by htmx, so the notice is what tells the operator the visible data
// is stale. These nodes are just enough DOM for it: a <main> children list,
// element creation, and id lookup.
function makeNode(tag) {
    const attributes = {};
    const node = {
        tagName: String(tag).toUpperCase(),
        attributes,
        className: "",
        textContent: "",
        parentNode: null,
        setAttribute(name, value) { attributes[name] = String(value); },
        getAttribute(name) { return Object.prototype.hasOwnProperty.call(attributes, name) ? attributes[name] : null; },
    };
    // The DOM reflects `element.id` into the id attribute, and the notice is
    // looked up by that attribute.
    Object.defineProperty(node, "id", {
        get() { return attributes.id || ""; },
        set(value) { attributes.id = String(value); },
    });
    return node;
}

function makeContainer(tag) {
    const node = makeNode(tag);
    node.childNodes = [];
    Object.defineProperty(node, "firstChild", { get() { return node.childNodes[0] || null; } });
    node.insertBefore = (child, before) => {
        const index = before ? node.childNodes.indexOf(before) : -1;
        if (index < 0) node.childNodes.push(child); else node.childNodes.splice(index, 0, child);
        child.parentNode = node;
        return child;
    };
    node.removeChild = (child) => {
        const index = node.childNodes.indexOf(child);
        if (index >= 0) node.childNodes.splice(index, 1);
        child.parentNode = null;
        return child;
    };
    return node;
}

const mainNode = makeContainer("main");

function degradationNotices() {
    return mainNode.childNodes.filter((node) => node.attributes.id === "taskq-poll-degradation");
}

const toggleAttributes = { "aria-pressed": "false" };
const toggleButton = {
    attributes: toggleAttributes,
    closest(selector) { return selector === "[data-theme-toggle]" ? toggleButton : null; },
    setAttribute(name, value) { toggleAttributes[name] = String(value); },
    getAttribute(name) { return Object.prototype.hasOwnProperty.call(toggleAttributes, name) ? toggleAttributes[name] : null; },
};

function makeForm({ formClasses, dataset = {}, confirmLabel = null }) {
    return {
        classList: makeClassList(formClasses || []),
        dataset,
        querySelector(selector) {
            if (selector !== "[data-confirm-label]" || confirmLabel === null) return null;
            return { dataset: { confirmLabel } };
        },
    };
}

function event(target) {
    return {
        target,
        defaultPrevented: false,
        preventDefault() { this.defaultPrevented = true; log.push("preventDefault"); },
    };
}

global.window = {
    matchMedia(query) {
        return { matches: query === "(prefers-color-scheme: dark)" && scenario.includes("system-dark") };
    },
    confirm(message) {
        log.push(`confirm:${message}`);
        return scenario.endsWith("accept");
    },
};
if (!scenario.includes("no-lucide") && scenario !== "icons-boot") {
    global.window.lucide = { createIcons() { log.push("icons"); } };
}

global.document = {
    readyState: scenario.includes("already-parsed") ? "complete" : "loading",
    documentElement,
    addEventListener(name, fn) { (listeners[name] = listeners[name] || []).push(fn); },
    querySelectorAll(selector) { return selector === "[data-theme-toggle]" ? [toggleButton] : []; },
    querySelector(selector) { return selector === "main" ? mainNode : null; },
    createElement(tag) { return makeNode(tag); },
    getElementById(id) { return mainNode.childNodes.find((node) => node.attributes.id === id) || null; },
};

function fire(name, evt) {
    const dispatched = evt || {};
    if (!dispatched.type) dispatched.type = name;
    (listeners[name] || []).forEach((fn) => fn(dispatched));
}

require(scriptPath);

const out = {
    darkAtLoad: documentElement.classList.contains("dark"),
    ariaPressedAtLoad: toggleButton.getAttribute("aria-pressed"),
    events: null,
    theme: null,
};

if (!scenario.startsWith("icons") && !scenario.startsWith("submit-")) {
    fire("DOMContentLoaded", {});
    out.ariaPressedAtReady = toggleButton.getAttribute("aria-pressed");
}

if (scenario.includes("toggle")) {
    fire("click", event(toggleButton));
}

if (scenario === "click-elsewhere") {
    const link = { closest() { return null; } };
    fire("click", event(link));
}

if (scenario.startsWith("icons")) {
    // chrome.js loads before lucide.min.js in <head>. Make the library
    // available at DOM ready so this cannot pass through an early-only call.
    if (scenario === "icons-boot") {
        global.window.lucide = { createIcons() { log.push("icons"); } };
    }
    fire("DOMContentLoaded", {});
    fire("htmx:afterSwap", {});
    out.ariaPressedAtReady = toggleButton.getAttribute("aria-pressed");
}

if (scenario.startsWith("refresh-")) {
    // htmx does not swap an error response, so a timed-out poll reaches the
    // page only through these events.
    if (scenario === "refresh-client-timeout" || scenario === "refresh-client-timeout-recovered") {
        fire("htmx:timeout", { detail: { xhr: { status: 0 } } });
    } else {
        fire("htmx:responseError", { detail: { xhr: { status: 503 } } });
    }
    const first = degradationNotices();
    out.refresh = {
        noticesAfterFailure: first.length,
        firstChildIsNotice: mainNode.firstChild === first[0],
        role: first[0] ? first[0].getAttribute("role") : null,
        text: first[0] ? first[0].textContent : null,
    };
    if (scenario === "refresh-failed-twice") {
        fire("htmx:responseError", { detail: { xhr: { status: 503 } } });
        out.refresh.noticesAfterSecondFailure = degradationNotices().length;
        out.refresh.sameNode = degradationNotices()[0] === first[0];
    }
    if (scenario === "refresh-network-failure") {
        fire("htmx:sendError", { detail: { xhr: { status: 0 } } });
        out.refresh.textAfterLostConnection = degradationNotices()[0].textContent;
    }
    if (scenario === "refresh-recovered" || scenario === "refresh-client-timeout-recovered") {
        fire("htmx:afterSwap", {});
        out.refresh.noticesAfterSwap = degradationNotices().length;
    }
}

if (scenario.startsWith("submit-")) {
    const forms = {
        "submit-deregister-cancel": makeForm({ formClasses: ["deregister-form"], dataset: { actor: "billing" } }),
        "submit-deregister-accept": makeForm({ formClasses: ["deregister-form"], dataset: { actor: "billing" } }),
        "submit-reset-cancel": makeForm({ formClasses: ["reset-form"], dataset: { bucketName: "emails" } }),
        "submit-reset-accept": makeForm({ formClasses: ["reset-form"], dataset: { bucketName: "emails" } }),
        "submit-job-confirm-cancel": makeForm({
            formClasses: ["inline"],
            confirmLabel: "Cancel job 123?",
        }),
        "submit-job-confirm-accept": makeForm({
            formClasses: ["inline"],
            confirmLabel: "Cancel job 123?",
        }),
        "submit-unrelated-form": makeForm({ formClasses: ["m-0"] }),
    };
    const evt = event(forms[scenario]);
    fire("submit", evt);
    out.prevented = evt.defaultPrevented;
}

out.darkAfter = documentElement.classList.contains("dark");
out.ariaPressedAfter = toggleButton.getAttribute("aria-pressed");
out.theme = storage.theme === undefined ? null : storage.theme;
out.events = log.slice();
process.stdout.write(JSON.stringify(out));
"""


def _run_chrome(scenario: str, *, theme: str | None = None) -> dict[str, Any]:
    node = shutil.which("node")
    assert node is not None, "node is not on PATH: chrome.js behaviour is driven under Node"
    prefix = f"global.__storedTheme = {json.dumps(theme)};\n" if theme is not None else ""
    result = subprocess.run(  # noqa: S603  # Why: fixed argv, no shell; the script and scenario are this module's own constants.
        [
            node,
            "--disallow-code-generation-from-strings",
            "-e",
            prefix + _HARNESS,
            "--",
            str(CHROME_JS),
            scenario,
        ],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        # Surface the child's stderr: a harness crash (a stub drift, a broken
        # chrome.js) must name the JS error, not just the exit status.
        pytest.fail(
            f"the chrome harness exited {result.returncode} for {scenario!r}\n{result.stderr}"
        )
    return json.loads(result.stdout)


@requires_node
@pytest.mark.parametrize(
    ("scenario", "theme", "expected_dark"),
    [
        ("system-dark-no-preference", None, True),
        ("system-light-no-preference", None, False),
        ("system-light-stored-dark", "dark", True),
        ("system-dark-stored-light", "light", False),
    ],
)
def test_dark_mode_is_applied_before_first_paint(
    scenario: str, theme: str | None, expected_dark: bool
) -> None:
    """The chrome adds `.dark` on documentElement during the <head> load: a
    stored choice wins, otherwise the system preference decides, and the toggle
    button's aria-pressed syncs on DOM ready."""
    out = _run_chrome(scenario, theme=theme)
    assert out["darkAtLoad"] is expected_dark, out
    assert out["ariaPressedAtReady"] == ("true" if expected_dark else "false"), out


@requires_node
def test_theme_toggle_persists_light_when_dark_is_switched_off() -> None:
    """Switching dark off persists "light" and updates aria-pressed so the next
    navigation paints light without waiting for the system preference."""
    out = _run_chrome("toggle-from-dark", theme="dark")
    assert out["darkAtLoad"] is True, out
    assert out["ariaPressedAtReady"] == "true", out
    assert out["darkAfter"] is False, out
    assert out["ariaPressedAfter"] == "false", out
    assert out["theme"] == "light", out


@requires_node
def test_theme_toggle_persists_dark_when_light_is_switched_on() -> None:
    out = _run_chrome("toggle-from-light", theme="light")
    assert out["darkAtLoad"] is False, out
    assert out["ariaPressedAtReady"] == "false", out
    assert out["darkAfter"] is True, out
    assert out["ariaPressedAfter"] == "true", out
    assert out["theme"] == "dark", out


@requires_node
def test_theme_toggle_survives_a_browser_with_storage_disabled() -> None:
    """Storage access throws when the browser disables it: the choice cannot
    be persisted, but the toggle must still switch the page and the rest of
    the chrome must still load."""
    out = _run_chrome("storage-blocked-toggle")
    assert out["darkAtLoad"] is False, out
    assert out["darkAfter"] is True, out
    assert out["theme"] is None, out


@requires_node
def test_clicks_outside_the_toggle_leave_the_theme_alone() -> None:
    """The toggle listener is delegated on the document for swapped-in
    chrome: a click anywhere else on the page must not flip the theme."""
    out = _run_chrome("click-elsewhere", theme="dark")
    assert out["darkAfter"] is True, out
    assert out["theme"] == "dark", out


@requires_node
def test_icons_are_created_at_boot_and_after_every_htmx_swap() -> None:
    out = _run_chrome("icons-boot")
    assert out["events"] == ["icons", "icons"], out


@requires_node
def test_icons_are_created_immediately_when_the_document_is_already_parsed() -> None:
    out = _run_chrome("icons-already-parsed")
    assert out["events"] == ["icons", "icons"], out


@requires_node
def test_icon_boot_survives_a_deployment_without_the_icon_library() -> None:
    out = _run_chrome("icons-no-lucide")
    assert out["events"] == [], out


@requires_node
def test_deregister_form_asks_the_exact_prompt_and_cancels_on_dismiss() -> None:
    out = _run_chrome("submit-deregister-cancel")
    assert out["events"] == ["confirm:Deregister billing?", "preventDefault"], out
    assert out["prevented"] is True, out


@requires_node
@pytest.mark.parametrize(
    ("scenario", "prompt"),
    [
        ("submit-deregister-accept", "Deregister billing?"),
        ("submit-reset-accept", "Reset rate limit bucket 'emails' to full capacity?"),
        ("submit-job-confirm-accept", "Cancel job 123?"),
    ],
)
def test_destructive_form_submits_when_its_prompt_is_accepted(scenario: str, prompt: str) -> None:
    out = _run_chrome(scenario)
    assert out["events"] == [f"confirm:{prompt}"], out
    assert out["prevented"] is False, out


@requires_node
def test_rate_limit_reset_asks_the_exact_prompt_from_the_data_attribute() -> None:
    out = _run_chrome("submit-reset-cancel")
    assert out["events"] == [
        "confirm:Reset rate limit bucket 'emails' to full capacity?",
        "preventDefault",
    ], out


@requires_node
def test_data_confirm_label_prompt_guards_its_form() -> None:
    out = _run_chrome("submit-job-confirm-cancel")
    assert out["events"] == ["confirm:Cancel job 123?", "preventDefault"], out


@requires_node
def test_forms_without_a_confirmation_contract_submit_untouched() -> None:
    """The listener is delegated on the document for every form: a form with
    no confirm contract must not be prompted or blocked."""
    out = _run_chrome("submit-unrelated-form")
    assert out["events"] == [], out
    assert out["prevented"] is False, out


# ── Failed background refreshes ─────────────────────────────────────────
#
# htmx swaps a 2xx and discards every other response, so a poll whose read
# timed out (the admin answers 503) leaves the last good data on screen. The
# chrome's notice is what makes that degradation visible.


@requires_node
def test_a_failed_refresh_shows_a_visible_alert_above_the_page_content() -> None:
    out = _run_chrome("refresh-failed")["refresh"]
    assert out["noticesAfterFailure"] == 1, out
    assert out["firstChildIsNotice"] is True, "the notice must be visible without scrolling"
    assert out["role"] == "alert", out
    assert "Refresh failed" in out["text"], out
    assert "503" in out["text"], out
    assert "last successful refresh" in out["text"], out


@requires_node
def test_repeated_refresh_failures_keep_one_notice() -> None:
    """A poll that fails every interval must not stack notices or re-announce
    an unchanged condition."""
    out = _run_chrome("refresh-failed-twice")["refresh"]
    assert out["noticesAfterSecondFailure"] == 1, out
    assert out["sameNode"] is True, out


@requires_node
def test_a_lost_connection_replaces_the_status_wording() -> None:
    out = _run_chrome("refresh-network-failure")["refresh"]
    assert "the server did not answer" in out["textAfterLostConnection"], out


@requires_node
def test_a_successful_refresh_clears_the_notice() -> None:
    out = _run_chrome("refresh-recovered")["refresh"]
    assert out["noticesAfterFailure"] == 1, out
    assert out["noticesAfterSwap"] == 0, "recovered data must remove the stale-data warning"


@requires_node
def test_a_client_timed_out_htmx_refresh_shows_a_visible_alert() -> None:
    """When htmx aborts a stalled request at its configured client timeout,
    ``htmx:timeout`` surfaces a stale-data alert instead of silently leaving
    old data on screen."""
    out = _run_chrome("refresh-client-timeout")["refresh"]
    assert out["noticesAfterFailure"] == 1, out
    assert out["firstChildIsNotice"] is True, out
    assert out["role"] == "alert", out
    assert "the request timed out" in out["text"], out
    assert "last successful refresh" in out["text"], out


@requires_node
def test_a_client_timeout_notice_clears_after_a_successful_swap() -> None:
    out = _run_chrome("refresh-client-timeout-recovered")["refresh"]
    assert out["noticesAfterFailure"] == 1, out
    assert out["noticesAfterSwap"] == 0, "recovered swap must clear the client timeout notice"
