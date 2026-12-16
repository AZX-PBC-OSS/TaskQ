/**
 * TaskQ Admin — Alpine.js components.
 * Uses Alpine.data() registrations. Both /jobs and /history load this file:
 * /jobs renders #taskq-job-config (the jobsPage configuration, which also
 * carries the combobox's statuses) and /history renders only
 * #taskq-status-combobox-config. A page that rendered neither is broken, and
 * the load throws instead of letting the components run on defaults that
 * would hide it.
 */
(function () {
    "use strict";

    var ACTIVE_STATUSES = ["pending", "scheduled", "running"];
    var TERMINAL_STATUSES = ["succeeded", "failed", "cancelled", "crashed", "abandoned"];
    var ALL_STATUSES = ACTIVE_STATUSES.concat(TERMINAL_STATUSES);

    // Classes the page binds as whole strings (the CSP evaluator has no
    // ternaries, and Tailwind's scanner needs each literal intact).
    var TAB_ACTIVE_CLASS = "border-blue-500 text-blue-600 dark:text-blue-400";
    var TAB_IDLE_CLASS =
        "border-transparent text-slate-500 hover:text-slate-700 dark:hover:text-slate-300 hover:border-slate-300";
    // Up to this many selected statuses render as inline chips; any
    // remainder is counted by the sibling "+N more" badge.
    var MAX_INLINE_CHIPS = 3;
    // Client-side ceiling on a live-refresh fetch: sits above the server's
    // bounded-read timeout (so genuine 503 answers arrive intact) while still
    // surfacing a stale-data notice if a proxy or VPN silently drops packets.
    var POLL_TIMEOUT_MS = 15000;

    // ── The status colors' single client-side source ────────────────────
    // The server renders the maps into the inert #taskq-status-classes JSON
    // island (from admin/_constants.py - the same map job_card's
    // status_badge macro renders badges from). The three maps below are
    // DERIVED views of it, never hand-maintained: a status color changes
    // in the Python dict or nowhere.
    var SERVER_CLASSES = JSON.parse(
        document.getElementById("taskq-status-classes").textContent
    );

    // The page's own configuration, from the inert islands the templates
    // render. Both pages load this file: /jobs renders #taskq-job-config (the
    // full jobsPage configuration, whose allStatuses/selectedStatuses are also
    // the combobox's), /history renders #taskq-status-combobox-config alone.
    // A page that rendered neither is broken, and throwing here names it
    // instead of letting the components run on defaults.
    var JOB_CONFIG_ISLAND = document.getElementById("taskq-job-config");
    var STATUS_CONFIG_ISLAND = document.getElementById("taskq-status-combobox-config");
    if (!JOB_CONFIG_ISLAND && !STATUS_CONFIG_ISLAND) {
        throw new Error(
            "admin.js: the page rendered neither #taskq-status-combobox-config "
            + "nor #taskq-job-config"
        );
    }
    var STATUS_CONFIG = JSON.parse(
        (STATUS_CONFIG_ISLAND || JOB_CONFIG_ISLAND).textContent
    );
    var JOB_CONFIG = JOB_CONFIG_ISLAND
        ? JSON.parse(JOB_CONFIG_ISLAND.textContent)
        : null;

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
        // Configured by #taskq-job-config, which only /jobs renders: the
        // factory is registered below only on that page, so /history never
        // starts a poll or opens a stream for a table it does not have.
        var jobsPageComponent = function () {
            var cfg = JOB_CONFIG;
            return {
                tab: cfg.tab || "live",
                basePath: cfg.basePath || "",
                pollIntervalMs: cfg.pollIntervalMs || 5000,
                sort: cfg.sort || "",
                order: cfg.order || "desc",
                liveOn: cfg.liveOn !== false,
                // The filtered set's size (the header's "of N"). Seeded from
                // the server render and re-read from every swapped table
                // fragment's data-total - the total the server already
                // computed for exactly those rows, so no second count
                // request exists to race or describe a different filter.
                totalCount: cfg.totalCount || 0,
                // Whether totalCount is a lower bound: the server stops
                // counting at its cap and reports a floor (such as "1,000+")
                // rather than a figure it did not measure. Seeded from the
                // server render and re-read from every swapped fragment's
                // data-total-capped (an absent attribute means an exact
                // count).
                totalCountCapped: cfg.totalCountCapped === true,
                // The CURRENT page's row count, synced from the swapped
                // table after every refresh (the range's upper bound).
                pageRows: cfg.totalRows || 0,
                // The polite live region's text (jobs.html's sr-only
                // role="status" span). Updated only on operator-initiated
                // swaps: the 2-second live poll updates the visual counter
                // alone, or a busy queue would chatter at screen readers.
                statusAnnouncement: "",
                // Set when the HTMX request that is about to swap the table
                // came from inside the table itself (a pagination link or a
                // sort header): the swapped container takes focus so
                // keyboard focus is not dropped to document.body.
                pendingTableFocus: false,
                // A clicked location becomes current only when its fragment
                // actually swaps in. A failed request leaves the old page on
                // screen, so its cursor and ordering must not leak into polls.
                pendingTableLocation: null,
                // HTMX captures the table target before its request starts.
                // While that navigation owns the target, a poll must not
                // replace it and strand the later swap on a detached tree.
                tableNavigationPending: false,
                // Background reads are latest-request-wins, and an HTMX
                // navigation supersedes a poll already in flight. A late
                // poll must not restore older rows or an older total.
                tableRequestSerial: 0,
                // Set when a poll cannot install a fresh fragment; cleared
                // when a subsequent refresh lands.
                pollError: "",
                eventSource: null,
                pollTimer: null,
                // The page the operator is on. A full render seeds a
                // deep-linked cursor; later HTMX navigation replaces it.
                cursor: cfg.cursorId && cfg.cursorAt !== null && cfg.cursorAt !== undefined
                    ? { at: cfg.cursorAt, id: cfg.cursorId, dir: cfg.cursorDir || "next" }
                    : null,

                init: function () {
                    // Seeded to the exact text the server rendered so
                    // Alpine's first x-text run is a no-op mutation: a
                    // load-time announcement would speak over the operator
                    // for no new information. Seeded above the archived
                    // early return on purpose - the archived page's region
                    // must carry the same initial range, and only an
                    // operator swap ever changes it.
                    this.statusAnnouncement = "Showing " + this.rangeText + " results";
                    this.trackPagination();
                    this.trackTableSwaps();
                    if (this.tab !== "live") return;
                    // Live refresh is the poll plus the SSE accelerator; paused
                    // is neither, so the table stays exactly as the operator
                    // left it until they resume or act on it themselves.
                    if (this.liveOn) this.startLive();
                },

                // The header's total as the page spells it: an exact count,
                // or the cap's lower bound. Both the visible range and the
                // polite announcement read it, so the two cannot disagree
                // about whether the number is a floor. The explicit locale
                // matches the server's comma grouping under every browser locale.
                get totalDisplay() {
                    var formatted = this.totalCount.toLocaleString("en-US");
                    return this.totalCountCapped
                        ? formatted + "+"
                        : formatted;
                },

                get rangeText() {
                    if (!this.totalCount) return "0";
                    return "1\u2013" + this.pageRows + " of " + this.totalDisplay;
                },

                // The template's zero-argument views. The tagged
                // @alpinejs/csp evaluator resolves dot paths only, so every
                // derived value the page renders lives here instead of as
                // an expression, and every handler is argument-free (the
                // ones that need the element read it off the event).
                get liveTabClass() {
                    return this.tab === "live" ? TAB_ACTIVE_CLASS : TAB_IDLE_CLASS;
                },

                get archivedTabClass() {
                    return this.tab === "archived" ? TAB_ACTIVE_CLASS : TAB_IDLE_CLASS;
                },

                get isLiveTab() {
                    return this.tab === "live";
                },

                get isPaused() {
                    return !this.liveOn;
                },

                get liveInputValue() {
                    return this.liveOn ? "on" : "off";
                },

                get liveToggleClass() {
                    return this.liveOn ? "bg-blue-600" : "bg-slate-300 dark:bg-slate-600";
                },

                get liveKnobClass() {
                    return this.liveOn ? "translate-x-4" : "translate-x-0";
                },

                get liveLabelClass() {
                    return this.liveOn ? "text-green-600 dark:text-green-400" : "text-slate-400";
                },

                get liveLabelText() {
                    return this.liveOn ? "\u25cf Live" : "\u25cb Paused";
                },

                get hasPollError() {
                    return this.pollError !== "";
                },

                reloadPage: function () {
                    window.location.reload();
                },

                switchToLive: function () {
                    this.switchTab("live");
                },

                switchToArchived: function () {
                    this.switchTab("archived");
                },

                syncTotalFromContainer: function (container) {
                    // The swapped fragment carries the filtered total the
                    // server already computed for exactly those rows
                    // (data-total) and whether that number is a lower bound
                    // (data-total-capped). A fragment without data-total (or
                    // an unparsable value) keeps the last known total rather
                    // than zeroing the header; an absent capped flag means
                    // the total is exact.
                    if (!container) return;
                    var raw = container.getAttribute("data-total");
                    if (raw === null || raw === undefined) return;
                    var parsed = parseInt(raw, 10);
                    if (!isNaN(parsed) && parsed >= 0) this.totalCount = parsed;
                    this.totalCountCapped =
                        container.getAttribute("data-total-capped") === "true";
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
                        // Supersede a background read as soon as the operator
                        // starts a navigation, not only after its swap lands.
                        self.tableRequestSerial += 1;
                        var detail = evt.detail || {};
                        var cfg = detail.requestConfig;
                        var target = detail.target || (cfg && cfg.target);
                        if (target && target.id === "job-table-container") {
                            self.tableNavigationPending = true;
                        }
                        var path = detail.path || (cfg && cfg.path) || "";
                        var qs = new URLSearchParams(path.split("?")[1] || "");
                        var at = qs.get("cursor_at");
                        var id = qs.get("cursor_id") || "";
                        // An empty value is a real seam inside a nullable
                        // sort's NULL range, not an absent cursor. Stage the
                        // location until afterSwap: beforeRequest alone does
                        // not mean the operator reached this page.
                        var cursor = at !== null && id
                            ? { at: at, id: id, dir: qs.get("cursor_dir") || "next" }
                            : null;
                        self.pendingTableLocation = {
                            sort: qs.get("sort") || "",
                            order: qs.get("order") || "desc",
                            cursor: cursor,
                        };
                        // A request triggered from inside the table (a
                        // pagination link or a sort header) is the operator
                        // moving their own reading position, so the swapped
                        // container will take focus when it lands. Any other
                        // trigger (a filter submit, a tab switch, the live
                        // toggle) leaves focus where the operator put it.
                        // Guarded: closest is a DOM method some simplified
                        // environments (and detached elements) lack.
                        var trigger = detail.elt || evt.target;
                        self.pendingTableFocus = !!(trigger
                            && typeof trigger.closest === "function"
                            && trigger.closest("#job-table-container") !== null);
                    };
                    document.body.addEventListener("htmx:beforeRequest", this._onHtmxRequest);
                    this._onHtmxAfterRequest = function (evt) {
                        // A failed navigation has no afterSwap. Release the
                        // poll exclusion here so one refused request does not
                        // freeze live refresh for the rest of the page's life.
                        var detail = evt.detail || {};
                        var cfg = detail.requestConfig;
                        var target = detail.target || (cfg && cfg.target);
                        if (target && target.id === "job-table-container") {
                            self.tableNavigationPending = false;
                            // Successful requests already committed this in
                            // afterSwap. Here it is the failed/no-swap residue.
                            self.pendingTableLocation = null;
                        }
                    };
                    document.body.addEventListener("htmx:afterRequest", this._onHtmxAfterRequest);
                },

                syncPageRows: function () {
                    var swapped = document.querySelector("#job-table-container tbody");
                    this.pageRows = swapped ? swapped.querySelectorAll("tr").length : 0;
                },

                trackTableSwaps: function () {
                    // Every table swap - archived has no poll to repair the
                    // header after an HTMX filter submit - syncs the page's
                    // row count and the filtered total from the swapped
                    // fragment itself, and announces the new range politely.
                    // On an outerHTML swap of the container the swap event's
                    // detail.target is the OLD detached element (vendored
                    // htmx.min.js), so the live element is always looked up
                    // by id: reading data-total or focusing the detached node
                    // would read stale state and silently do nothing.
                    if (!window.htmx) return;
                    var self = this;
                    this._onHtmxSwap = function (evt) {
                        var detail = evt.detail || {};
                        var target = detail.target || detail.elt;
                        if (!target || target.id !== "job-table-container") return;
                        self.tableNavigationPending = false;
                        if (self.pendingTableLocation) {
                            self.sort = self.pendingTableLocation.sort;
                            self.order = self.pendingTableLocation.order;
                            self.cursor = self.pendingTableLocation.cursor;
                            self.pendingTableLocation = null;
                        }
                        var liveContainer = document.getElementById("job-table-container");
                        self.pollError = "";
                        self.syncPageRows();
                        self.syncTotalFromContainer(liveContainer);
                        self.statusAnnouncement = "Showing " + self.rangeText + " results";
                        if (self.pendingTableFocus) {
                            self.pendingTableFocus = false;
                            if (liveContainer && typeof liveContainer.focus === "function") {
                                liveContainer.focus();
                            }
                        }
                    };
                    document.body.addEventListener("htmx:afterSwap", this._onHtmxSwap);
                },

                switchTab: function (t) {
                    if (this.tab === t) return;
                    this.tab = t;
                    // Reconcile the live transport with the tab the operator
                    // is NOW on, before its request is even issued: Live with
                    // the toggle on needs the poll and SSE running (they were
                    // never started when the page opened on Archived), and
                    // leaving them running would poll the archive view in the
                    // background. Paused (liveOn === false) stays paused -
                    // resuming is the operator's own act (toggleLive), never
                    // a side effect of a tab switch.
                    if (t === "live" && this.liveOn) this.startLive();
                    else this.stopLive();
                    var form = document.getElementById("job-filters");
                    if (form) {
                        // The tab race: Alpine's :value binding on the hidden
                        // input flushes asynchronously, but requestSubmit()
                        // below runs synchronously - the submitted form would
                        // carry the PREVIOUS tab (the server then renders the
                        // tab the operator just left). The value is set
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
                        // A frame that cannot be parsed or applied costs this
                        // one push only: polling stays the source of truth.
                        try { self.handleStateChange(JSON.parse(evt.data)); } catch {}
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
                    // htmx resolved its target before the request. Starting a
                    // poll now would let an earlier response replace that
                    // target, so the operator's later fragment would swap
                    // into a detached tree and never reach the visible page.
                    if (this.tableNavigationPending) return;
                    var requestSerial = ++this.tableRequestSerial;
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
                    var fetchOptions = { headers: { "HX-Request": "true" } };
                    var abortController = typeof AbortController === "function"
                        ? new AbortController()
                        : null;
                    var timeoutId = null;
                    var timedOut = false;
                    if (abortController) {
                        fetchOptions.signal = abortController.signal;
                        timeoutId = setTimeout(function () {
                            timedOut = true;
                            abortController.abort();
                        }, POLL_TIMEOUT_MS);
                    }
                    var clearFetchTimeout = function () {
                        if (timeoutId !== null) {
                            clearTimeout(timeoutId);
                            timeoutId = null;
                        }
                    };
                    fetch(this.basePath + "/jobs?" + params.toString(), fetchOptions)
                        .then(function (r) {
                            if (requestSerial !== self.tableRequestSerial) return null;
                            // A live poll cannot complete sign-in itself, and
                            // swapping a refusal into #job-table-container
                            // leaves the operator stranded. When the server
                            // names a sign-in path in HX-Redirect, perform a
                            // defence-in-depth same-origin check (the server
                            // already validates it) before navigating; when no
                            // redirect is available, surface a visible notice
                            // so stale rows never look live.
                            if (r.status === 401) {
                                var target = r.headers.get("HX-Redirect");
                                if (
                                    target
                                    && target.indexOf("/") === 0
                                    && target.indexOf("//") !== 0
                                    && target.indexOf("\\") === -1
                                ) {
                                    window.location.assign(target);
                                    return null;
                                }
                                self.pollError = "Live refresh refused (401): authentication required. Displayed jobs may be stale \u2014 reload the page to sign in again.";
                                return null;
                            }
                            if (r.status === 403) {
                                self.pollError = "Live refresh refused (403): access denied. Displayed jobs may be stale.";
                                return null;
                            }
                            // A timed-out or unavailable read answers 503 with
                            // the error page, which carries no table to swap:
                            // without this the operator would read rows from
                            // before the outage as if they were live.
                            if (r.status === 503) {
                                self.pollError = "Live refresh timed out (503): the database did not answer in time. Displayed jobs may be stale; the page retries on the next poll.";
                                return null;
                            }
                            // Any other refusal or failure is surfaced for the
                            // same reason: stale rows must never look live.
                            if (r.status >= 400) {
                                self.pollError = "Live refresh failed (" + r.status + "): displayed jobs may be stale. The page retries on the next poll.";
                                return null;
                            }
                            return r.text();
                        })
                        .then(function (html) {
                            clearFetchTimeout();
                            if (html === null) return;
                            if (requestSerial !== self.tableRequestSerial) return;
                            // The operator's HTMX swap may have landed while
                            // this read was in flight. Its captured container
                            // is then detached, so neither its rows nor its
                            // total describe the live page any more.
                            if (document.getElementById("job-table-container") !== container) return;
                            var tmp = document.createElement("div");
                            tmp.innerHTML = html;
                            var el = tmp.querySelector("#job-table-container");
                            if (el) {
                                container.outerHTML = el.outerHTML;
                                self.pollError = "";
                                // This fetch swap has no htmx lifecycle. Tell
                                // the shared chrome to clear any stale-data
                                // alert left by an earlier failed HTMX request
                                // without faking an operator-initiated swap.
                                document.dispatchEvent(new CustomEvent("taskq:refreshSuccess"));
                            }
                            if (window.lucide) lucide.createIcons();
                            // The range follows the table the operator is
                            // actually reading, and the filtered total comes
                            // from the same swapped fragment - the poll never
                            // announces (statusAnnouncement is untouched:
                            // this is a background refresh, not an operator
                            // action) and never steals focus.
                            self.syncPageRows();
                            self.syncTotalFromContainer(el);
                        })
                        .catch(function (err) {
                            clearFetchTimeout();
                            // A poll that timed out or never reached the server
                            // leaves the same stale rows a refused one would,
                            // so it is surfaced rather than swallowed.
                            if (requestSerial !== self.tableRequestSerial) return;
                            if (timedOut || (err && err.name === "AbortError")) {
                                self.pollError = "Live refresh timed out: the admin server did not answer in time. Displayed jobs may be stale; the page retries on the next poll.";
                                return;
                            }
                            self.pollError = "Live refresh failed: the admin server could not be reached. Displayed jobs may be stale; the page retries on the next poll.";
                        });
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
                    if (this._onHtmxAfterRequest) {
                        document.body.removeEventListener("htmx:afterRequest", this._onHtmxAfterRequest);
                        this._onHtmxAfterRequest = null;
                    }
                }
            };
        };

        if (JOB_CONFIG) {
            Alpine.data("jobsPage", jobsPageComponent);
        }

        // ── statusCombobox component ────────────────────────────────────
        Alpine.data("statusCombobox", function () {
            var cfg = STATUS_CONFIG;
            // Honor the server's status list for the page's filter (the jobs
            // page offers all 8 on Live and only the 5 terminal statuses on
            // Archived; the history page offers all 8) while filtering to
            // known status metadata and preserving server order.
            var configuredStatuses = Array.isArray(cfg.allStatuses)
                ? cfg.allStatuses.filter(function (name, idx, list) {
                    return typeof name === "string"
                        && list.indexOf(name) === idx
                        && (Object.prototype.hasOwnProperty.call(CHIP_COLORS, name)
                            || ALL_STATUSES.indexOf(name) >= 0);
                })
                : [];
            var availableStatuses = configuredStatuses.length > 0
                ? configuredStatuses
                : ALL_STATUSES.slice();
            return {
                open: false,
                selected: (cfg.selectedStatuses || []).slice(),
                allStatuses: availableStatuses,

                get displayText() {
                    if (this.selected.length === 0) return "All statuses";
                    if (this.selected.length >= this.allStatuses.length) return "All statuses";
                    if (this.selected.length <= 2) return this.selected.join(", ");
                    return this.selected.length + " selected";
                },

                // The x-for rows render one object per option, each carrying
                // its own label and classes: a CSP dot path can read
                // `option.textClass`, but not `statusColor(option.name)`.
                get statusOptions() {
                    var self = this;
                    return this.allStatuses.map(function (name) {
                        return {
                            name: name,
                            selected: self.selected.indexOf(name) >= 0,
                            textClass: self.statusColor(name),
                        };
                    });
                },

                get selectedOptions() {
                    var self = this;
                    return this.selected.map(function (name) {
                        return {
                            name: name,
                            chipClass: self.chipColor(name),
                            // The chip's removal button is an "&times;" glyph:
                            // without a name it announces as "times" instead
                            // of naming the status it drops.
                            removeLabel: "Remove " + name,
                        };
                    });
                },

                get submittedOptions() {
                    // No selection means no status restriction. Name every
                    // available status explicitly: /history interprets an
                    // omitted status parameter as its terminal-only default.
                    return this.selected.length > 0 ? this.selectedOptions : this.statusOptions;
                },

                get visibleSelectedOptions() {
                    return this.selectedOptions.slice(0, MAX_INLINE_CHIPS);
                },

                get showSelectedChips() {
                    return this.selected.length > 0;
                },

                get showOverflowBadge() {
                    return this.selected.length > MAX_INLINE_CHIPS;
                },

                get overflowBadgeText() {
                    return "+" + (this.selected.length - MAX_INLINE_CHIPS) + " more";
                },

                toggleOpen: function () { this.open = !this.open; },
                closeOpen: function () { this.open = false; },

                closeOnEscape: function () {
                    // Escape closes the dropdown and hands focus back to the
                    // trigger: the focused checkbox is inside the popup, so
                    // closing it would otherwise drop focus to document.body
                    // and strand a keyboard operator mid-filter. A closed
                    // combobox ignores the key, leaving the page's own Escape
                    // handling alone.
                    if (!this.open) return;
                    this.open = false;
                    var trigger = this.$refs && this.$refs.trigger;
                    if (trigger && typeof trigger.focus === "function") {
                        trigger.focus();
                    }
                },

                // The event-carrying handlers: CSP expressions pass no
                // arguments, so the clicked control's own value is read off
                // the event. Both funnel into toggle(status), the selection's
                // single mutation path.
                toggleFromEvent: function (evt) { this.toggle(evt.currentTarget.value); },
                removeFromEvent: function (evt) {
                    var status = evt.currentTarget.dataset.status;
                    var idx = this.selected.indexOf(status);
                    // Capture component refs/root before removal: inside a
                    // chip's click handler, $el is the button Alpine is about
                    // to detach from the DOM.
                    var refs = this.$refs;
                    var chipsRoot = (refs && refs.chips) || this.$root || this.$el;
                    var trigger = refs && refs.trigger;
                    this.toggle(status);
                    var restoreFocus = function () {
                        var buttons = chipsRoot && typeof chipsRoot.querySelectorAll === "function"
                            ? chipsRoot.querySelectorAll("[data-status-chip-remove]")
                            : [];
                        var target = buttons.length > 0
                            ? buttons[Math.min(Math.max(idx, 0), buttons.length - 1)]
                            : trigger;
                        if (target && typeof target.focus === "function") {
                            target.focus();
                        }
                    };
                    if (typeof this.$nextTick === "function") {
                        this.$nextTick(restoreFocus);
                    } else {
                        restoreFocus();
                    }
                },

                toggle: function (s) {
                    var idx = this.selected.indexOf(s);
                    if (idx >= 0) this.selected.splice(idx, 1);
                    else this.selected.push(s);
                },

                selectAll: function () { this.selected = this.allStatuses.slice(); },
                selectActive: function () {
                    var available = this.allStatuses;
                    this.selected = ACTIVE_STATUSES.filter(function (s) {
                        return available.indexOf(s) >= 0;
                    });
                },
                selectTerminal: function () {
                    var available = this.allStatuses;
                    this.selected = TERMINAL_STATUSES.filter(function (s) {
                        return available.indexOf(s) >= 0;
                    });
                },
                selectNone: function () { this.selected = []; },

                statusColor: function (s) { return STATUS_COLORS[s] || ""; },
                chipColor: function (s) { return CHIP_COLORS[s] || ""; },
            };
        });
    });
})();
