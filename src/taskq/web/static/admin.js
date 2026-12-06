/**
 * TaskQ Admin — Alpine.js components.
 * Uses Alpine.data() registrations; config passed via window.__taskqJobConfig.
 */
(function () {
    "use strict";

    var ACTIVE_STATUSES = ["pending", "scheduled", "running"];
    var TERMINAL_STATUSES = ["succeeded", "failed", "cancelled", "crashed", "abandoned"];
    var ALL_STATUSES = ACTIVE_STATUSES.concat(TERMINAL_STATUSES);

    // ── The status colors' single client-side source ────────────────────
    // The server emits the maps as JSON (window.__taskqStatusClasses,
    // rendered from admin/_constants.py - the same map job_card's
    // status_badge macro renders badges from). The three maps below are
    // DERIVED views of it, never hand-maintained: a status color changes
    // in the Python dict or nowhere.
    var SERVER_CLASSES = window.__taskqStatusClasses || { chip: {}, text: {}, badgeBase: "" };

    var STATUS_COLORS = {};
    var CHIP_COLORS = {};
    var BADGE_CLASSES = {};
    Object.keys(SERVER_CLASSES.chip).forEach(function (s) {
        CHIP_COLORS[s] = SERVER_CLASSES.chip[s];
        STATUS_COLORS[s] = SERVER_CLASSES.text[s] || "";
        BADGE_CLASSES[s] = SERVER_CLASSES.badgeBase + SERVER_CLASSES.chip[s];
    });

    document.addEventListener("alpine:init", function () {

        // ── jobsPage component ──────────────────────────────────────────
        Alpine.data("jobsPage", function () {
            var cfg = window.__taskqJobConfig || {};
            return {
                tab: cfg.tab || "live",
                basePath: cfg.basePath || "",
                realtimeMode: cfg.realtimeMode || "polling",
                pollIntervalMs: cfg.pollIntervalMs || 5000,
                actor: cfg.actor || "",
                queue: cfg.queue || "",
                timeRange: cfg.timeRange || "",
                timeFrom: cfg.timeFrom || "",
                timeTo: cfg.timeTo || "",
                identityKey: cfg.identityKey || "",
                fairnessKey: cfg.fairnessKey || "",
                search: cfg.search || "",
                sort: cfg.sort || "",
                order: cfg.order || "desc",
                liveOn: cfg.liveOn !== false,
                selectedStatuses: cfg.selectedStatuses || [],
                allStatuses: cfg.allStatuses || [],
                totalRows: cfg.totalRows || 0,
                // The filtered set's size, from /jobs/count (the header's
                // "of N"). Seeded from the server render; refreshed on
                // every poll and filter submit.
                totalCount: cfg.totalCount || 0,
                // Only the newest count request may update the header: archived
                // has no later poll to repair an older response arriving last.
                countRequestSerial: 0,
                // The CURRENT page's row count, synced from the swapped
                // table after every refresh (the range's upper bound).
                pageRows: cfg.totalRows || 0,
                eventSource: null,
                pollTimer: null,
                // The page the operator is on. A full render seeds a
                // deep-linked cursor; later HTMX navigation replaces it.
                cursor: cfg.cursorId && cfg.cursorAt !== null && cfg.cursorAt !== undefined
                    ? { at: cfg.cursorAt, id: cfg.cursorId, dir: cfg.cursorDir || "next" }
                    : null,

                init: function () {
                    this.trackPagination();
                    this.trackTableSwaps();
                    if (this.tab !== "live") return;
                    // Live refresh is the poll plus the SSE accelerator; paused
                    // is neither, so the table stays exactly as the operator
                    // left it until they resume or act on it themselves.
                    if (this.liveOn) this.startLive();
                },

                rangeText: function () {
                    if (!this.totalCount) return "0";
                    return "1\u2013" + this.pageRows + " of " + this.totalCount.toLocaleString();
                },

                refreshCount: function () {
                    // The header's "of N" counts against /jobs/count with
                    // the SAME filters the table polls with (the route
                    // builds its count from the page's own filter parse).
                    // Failure is non-fatal: the header keeps its last
                    // value, the poll's table refresh is the truth.
                    var self = this;
                    var form = document.getElementById("job-filters");
                    if (!form) return;
                    var requestSerial = ++this.countRequestSerial;
                    var fd = new FormData(form);
                    var params = new URLSearchParams(fd);
                    // /jobs/count declares exactly the filter fields it counts
                    // with and refuses anything else (its unknown-parameter
                    // guard), so the live toggle - a table-only UI field - is
                    // stripped here. Left in, every count poll would be refused
                    // and the header would freeze on its server-rendered number.
                    params.delete("live");
                    params.set("tab", this.tab);
                    fetch(this.basePath + "/jobs/count?" + params.toString())
                        .then(function (r) { return r.json(); })
                        .then(function (body) {
                            if (requestSerial !== self.countRequestSerial) return;
                            if (body && typeof body.count === "number") self.totalCount = body.count;
                        })
                        .catch(function () {});
                },

                startLive: function () {
                    // Polling is the source of truth: the events channel carries
                    // only the cancel fast-path (terminal writes and dispatch
                    // never NOTIFY it), so SSE can only bring a refresh forward,
                    // never replace the poll.
                    this.startPolling();
                    this.connectSSE();
                },

                stopLive: function () {
                    this.disconnectSSE();
                    this.stopPolling();
                },

                trackPagination: function () {
                    // htmx drives every request that can move the operator's
                    // page: a pagination link's path carries the cursor it
                    // follows, while a form submit (filters, tab switch, live
                    // toggle) never carries one and re-pages from the start.
                    // Syncing the cursor from each request path keeps the poll
                    // and the SSE refresh forward pointing at the page the
                    // operator is on. Guarded: htmx is absent on pages (and
                    // test harnesses) that never paginate.
                    if (!window.htmx) return;
                    var self = this;
                    this._onHtmxRequest = function (evt) {
                        var cfg = evt.detail && evt.detail.requestConfig;
                        var path = (evt.detail && evt.detail.path) || (cfg && cfg.path) || "";
                        var qs = new URLSearchParams(path.split("?")[1] || "");
                        self.sort = qs.get("sort") || "";
                        self.order = qs.get("order") || "desc";
                        var at = qs.get("cursor_at");
                        var id = qs.get("cursor_id") || "";
                        // An empty value is a real seam inside a nullable
                        // sort's NULL range, not an absent cursor.
                        if (at !== null && id) {
                            self.cursor = { at: at, id: id, dir: qs.get("cursor_dir") || "next" };
                        } else {
                            self.cursor = null;
                        }
                    };
                    document.body.addEventListener("htmx:beforeRequest", this._onHtmxRequest);
                },

                syncPageRows: function () {
                    var swapped = document.querySelector("#job-table-container tbody");
                    this.pageRows = swapped ? swapped.querySelectorAll("tr").length : 0;
                },

                trackTableSwaps: function () {
                    // Archived has no poll to correct the header after an
                    // HTMX filter submit. Every table swap syncs the visible
                    // row count and refetches the filtered total; without
                    // this, archived keeps the previous filter's range.
                    if (!window.htmx) return;
                    var self = this;
                    this._onHtmxSwap = function (evt) {
                        var detail = evt.detail || {};
                        var target = detail.target || detail.elt;
                        if (!target || target.id !== "job-table-container") return;
                        self.syncPageRows();
                        self.refreshCount();
                    };
                    document.body.addEventListener("htmx:afterSwap", this._onHtmxSwap);
                },

                switchTab: function (t) {
                    if (this.tab === t) return;
                    this.tab = t;
                    var form = document.getElementById("job-filters");
                    if (form) {
                        // The tab race: Alpine's :value binding on the hidden
                        // input flushes asynchronously, but requestSubmit()
                        // below runs synchronously - the submitted form would
                        // carry the PREVIOUS tab (the server then renders the
                        // tab the operator just left, and the next poll
                        // yanks the table back to it). The value is set
                        // directly; the binding agrees on its next flush.
                        var tabInput = form.querySelector('input[name="tab"]');
                        if (tabInput) tabInput.value = t;
                        form.requestSubmit();
                    }
                },

                toggleLive: function () {
                    this.liveOn = !this.liveOn;
                    if (this.liveOn) {
                        // Resuming reloads the table: whatever changed while
                        // it was frozen is fetched now rather than on the
                        // next poll tick.
                        this.startLive();
                        var form = document.getElementById("job-filters");
                        if (form) {
                            // Same race as switchTab above: the hidden live
                            // flag's :value binding would submit the stale
                            // value.
                            var liveInput = form.querySelector('input[name="live"]');
                            if (liveInput) liveInput.value = "on";
                            form.requestSubmit();
                        }
                    } else {
                        this.stopLive();
                    }
                },

                connectSSE: function () {
                    if (this.eventSource) return;
                    var self = this;
                    var es = new EventSource(this.basePath + "/sse/jobs");
                    this.eventSource = es;
                    es.addEventListener("state_change", function (evt) {
                        try { self.handleStateChange(JSON.parse(evt.data)); } catch (e) {}
                    });
                    // An error is left to EventSource itself, which reconnects
                    // with the server's retry interval: closing it here made a
                    // dropped connection (a proxy idle timeout, a server
                    // restart) permanent, with polling carrying the page alone
                    // for the rest of the visit. Polling stays the source of
                    // truth throughout, so the page never depends on the
                    // reconnect succeeding.
                    es.addEventListener("error", function () {});
                },

                disconnectSSE: function () {
                    if (this.eventSource) { this.eventSource.close(); this.eventSource = null; }
                },

                startPolling: function () {
                    if (this.pollTimer) return;
                    var self = this;
                    this.pollTimer = setInterval(function () { self.refreshTable(); }, this.pollIntervalMs);
                },

                stopPolling: function () {
                    if (this.pollTimer) { clearInterval(this.pollTimer); this.pollTimer = null; }
                },

                handleStateChange: function (evt) {
                    // An event in flight when the operator paused must not
                    // touch the frozen table.
                    if (!this.liveOn) return;
                    var jobId = evt.job_id;
                    var row = document.querySelector('tr[data-job-id="' + jobId + '"]');
                    if (row && evt.status) {
                        row.setAttribute("data-status", evt.status);
                        var badge = row.querySelector('[data-status-badge]');
                        if (badge) {
                            badge.textContent = evt.status;
                            badge.className = BADGE_CLASSES[evt.status] || "";
                        }
                        return;
                    }
                    // Anything the client cannot apply locally - a payload with
                    // no status (the cancel NOTIFY names the job only), or a
                    // transition for a job the table does not show (its listing
                    // membership just changed) - is answered by fetching the
                    // server's view, which is the only source of truth. On a
                    // cursor page that refresh is left to the poll, which
                    // refetches the operator's page in place: a cursor-less
                    // refresh from here would swap page one under the reader.
                    if (!this.cursor) this.refreshTable();
                },

                refreshTable: function () {
                    var self = this;
                    var container = document.getElementById("job-table-container");
                    if (!container) return;
                    var form = document.getElementById("job-filters");
                    if (!form) return;
                    var fd = new FormData(form);
                    var params = new URLSearchParams(fd);
                    params.set("tab", this.tab);
                    if (this.sort) params.set("sort", this.sort);
                    params.set("order", this.order);
                    // The poll refetches the page the operator is on: the
                    // cursor synced from the last pagination click rides
                    // along, so live mode never yanks a reader back to page
                    // one. A submit without a cursor (filters, tab switch,
                    // live toggle) cleared it, which is the explicit re-page.
                    var cursor = this.cursor;
                    if (cursor) {
                        params.set("cursor_at", cursor.at);
                        params.set("cursor_id", cursor.id);
                        params.set("cursor_dir", cursor.dir);
                    }
                    fetch(this.basePath + "/jobs?" + params.toString(), { headers: { "HX-Request": "true" } })
                        .then(function (r) { return r.text(); })
                        .then(function (html) {
                            var tmp = document.createElement("div");
                            tmp.innerHTML = html;
                            var el = tmp.querySelector("#job-table-container");
                            if (el) { container.outerHTML = el.outerHTML; }
                            if (window.lucide) lucide.createIcons();
                            // The range follows the table the operator is
                            // actually reading, and the filtered total
                            // refreshes alongside it.
                            self.syncPageRows();
                            self.refreshCount();
                        })
                        .catch(function () {});
                },

                destroy: function () {
                    this.stopLive();
                    if (this._onHtmxRequest) {
                        document.body.removeEventListener("htmx:beforeRequest", this._onHtmxRequest);
                        this._onHtmxRequest = null;
                    }
                    if (this._onHtmxSwap) {
                        document.body.removeEventListener("htmx:afterSwap", this._onHtmxSwap);
                        this._onHtmxSwap = null;
                    }
                }
            };
        });

        // ── statusCombobox component ────────────────────────────────────
        Alpine.data("statusCombobox", function () {
            var cfg = window.__taskqJobConfig || {};
            return {
                open: false,
                selected: (cfg.selectedStatuses || []).slice(),
                allStatuses: ALL_STATUSES,

                displayText: function () {
                    if (this.selected.length === 0) return "All statuses";
                    if (this.selected.length >= ALL_STATUSES.length) return "All statuses";
                    if (this.selected.length <= 2) return this.selected.join(", ");
                    return this.selected.length + " selected";
                },

                toggle: function (s) {
                    var idx = this.selected.indexOf(s);
                    if (idx >= 0) this.selected.splice(idx, 1);
                    else this.selected.push(s);
                },

                selectAll: function () { this.selected = ALL_STATUSES.slice(); },
                selectActive: function () { this.selected = ACTIVE_STATUSES.slice(); },
                selectTerminal: function () { this.selected = TERMINAL_STATUSES.slice(); },
                selectNone: function () { this.selected = []; },

                statusColor: function (s) { return STATUS_COLORS[s] || ""; },
                chipColor: function (s) { return CHIP_COLORS[s] || ""; },
            };
        });
    });
})();
