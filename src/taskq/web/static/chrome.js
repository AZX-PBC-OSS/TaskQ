/**
 * TaskQ Admin chrome: the global behaviour every page inherits — the
 * pre-paint dark-mode decision, the dark-mode toggle, Lucide icon
 * rendering, and the confirmation prompts on destructive forms.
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
        try { return localStorage.theme || null; } catch (e) { return null; }
    }

    function persistTheme(theme) {
        try { localStorage.theme = theme; } catch (e) { /* preference only */ }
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
