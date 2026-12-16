/**
 * TaskQ Admin chrome: the global behaviour every page inherits: the
 * pre-paint dark-mode decision, the dark-mode toggle, Lucide icon
 * rendering, the confirmation prompts on destructive forms, and the
 * visible degradation notice when a background refresh fails.
 *
 * Loaded synchronously from <head> so the theme is on documentElement
 * before first paint. Nothing here assumes the body exists yet: the
 * delegated listeners sit on `document`, and the icon boot waits for
 * DOMContentLoaded (or runs immediately on a late load).
 */
(function () {
    "use strict";

    // ── dark mode, before first paint ───────────────────────────────────

    // The toggle persists its choice under localStorage.theme. Storage
    // access throws when the browser has it disabled, which must cost the
    // persisted preference only — not the icon boot and confirms below.
    function storedTheme() {
        try { return localStorage.theme || null; } catch { return null; }
    }

    function persistTheme(theme) {
        try { localStorage.theme = theme; } catch { /* preference only */ }
    }

    function systemPrefersDark() {
        return window.matchMedia("(prefers-color-scheme: dark)").matches;
    }

    function syncThemeToggleState() {
        if (typeof document.querySelectorAll !== "function") return;
        var pressed = document.documentElement.classList.contains("dark") ? "true" : "false";
        document.querySelectorAll("[data-theme-toggle]").forEach(function (button) {
            if (typeof button.setAttribute === "function") {
                button.setAttribute("aria-pressed", pressed);
            }
        });
    }

    var theme = storedTheme();
    if (theme === "dark" || (!theme && systemPrefersDark())) {
        document.documentElement.classList.add("dark");
    }

    document.addEventListener("click", function (event) {
        var target = event.target;
        if (!target || typeof target.closest !== "function") return;
        if (!target.closest("[data-theme-toggle]")) return;
        persistTheme(document.documentElement.classList.toggle("dark") ? "dark" : "light");
        syncThemeToggleState();
    });

    // ── failed background refreshes ─────────────────────────────────────

    // htmx swaps a 2xx and discards anything else, so without this a poll
    // whose read timed out (the admin answers a timed-out read with a 503) or
    // a lost connection leaves stale data on screen with nothing saying so.
    // The notice keeps the last good render and labels it instead: the
    // operator sees the degradation and still reads the numbers they had,
    // and the next successful swap removes it. Its text carries the status
    // only, never server-supplied content, and it is built with textContent
    // so no response body can become markup.
    var DEGRADED_ID = "taskq-poll-degradation";

    function degradedNotice() {
        return document.getElementById(DEGRADED_ID);
    }

    function refreshFailureMessage(eventType, status) {
        var answered;
        if (eventType === "htmx:timeout") {
            answered = "the request timed out";
        } else {
            answered = status ? "the server answered " + status : "the server did not answer";
        }
        return (
            "Refresh failed: " + answered +
            ". The data shown here is from the last successful refresh."
        );
    }

    function reportRefreshFailure(event) {
        var main = document.querySelector("main");
        if (!main) return;
        var detail = event && event.detail;
        var xhr = detail && detail.xhr;
        var message = refreshFailureMessage(event && event.type, xhr && xhr.status);
        var notice = degradedNotice();
        if (notice) {
            // The same failure repeating must not re-announce itself, so only
            // a changed condition rewrites the alert's text.
            if (notice.textContent !== message) notice.textContent = message;
            return;
        }
        notice = document.createElement("div");
        notice.id = DEGRADED_ID;
        notice.setAttribute("role", "alert");
        notice.className =
            "bg-yellow-50 dark:bg-yellow-900/20 border border-yellow-200 " +
            "dark:border-yellow-800 rounded-lg p-3 text-sm mb-4 text-yellow-700 " +
            "dark:text-yellow-300";
        notice.textContent = message;
        main.insertBefore(notice, main.firstChild);
    }

    function clearRefreshFailure() {
        var notice = degradedNotice();
        if (notice && notice.parentNode) notice.parentNode.removeChild(notice);
    }

    // The three ways an htmx request fails without a body to swap: an answer
    // the server refused (4xx/5xx), a transport error with no answer, and the
    // client request timeout configured in _base.html's htmx-config meta. The
    // jobs page's fetch poll reports its successful swaps separately because
    // they do not pass through htmx's event lifecycle.
    document.addEventListener("htmx:responseError", reportRefreshFailure);
    document.addEventListener("htmx:sendError", reportRefreshFailure);
    document.addEventListener("htmx:timeout", reportRefreshFailure);
    document.addEventListener("htmx:afterSwap", clearRefreshFailure);
    document.addEventListener("taskq:refreshSuccess", clearRefreshFailure);

    // ── Lucide icons ────────────────────────────────────────────────────

    // The icon library is optional decoration: the vendored asset is local,
    // but a deployment that cannot load it must lose the icons, never the
    // page. htmx-swapped fragments carry icon nodes no other code touches.
    function createIcons() {
        if (window.lucide) window.lucide.createIcons();
    }

    function syncChrome() {
        createIcons();
        syncThemeToggleState();
    }

    document.addEventListener("htmx:afterSwap", syncChrome);
    if (document.readyState === "loading") {
        document.addEventListener("DOMContentLoaded", syncChrome);
    } else {
        syncChrome();
    }

    // ── destructive-action confirms ─────────────────────────────────────

    // Delegated at the document so forms that arrive in a swapped fragment
    // are covered too. Every message is built from data attributes, never
    // from markup interpolated into a script: the parser decodes attribute
    // entities before JS runs, so an interpolated name would be an
    // injection point.
    function confirmMessage(form) {
        if (form.classList.contains("deregister-form")) {
            return "Deregister " + (form.dataset.actor || "this actor") + "?";
        }
        if (form.classList.contains("reset-form")) {
            var bucket = form.dataset.bucketName || "this bucket";
            return "Reset rate limit bucket '" + bucket + "' to full capacity?";
        }
        var button = form.querySelector("[data-confirm-label]");
        return button ? button.dataset.confirmLabel : null;
    }

    document.addEventListener("submit", function (event) {
        var message = confirmMessage(event.target);
        if (message !== null && !window.confirm(message)) event.preventDefault();
    });
})();
