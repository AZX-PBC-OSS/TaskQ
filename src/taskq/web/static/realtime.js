(function () {
    "use strict";

    // The page's server-rendered inputs - the mounted URL prefix and the
    // poll cadence - arrive in one inert JSON island. Reading it here
    // fails loudly on a page that renders no island (or an island whose
    // keys drifted) instead of building prefix-less URLs, or arming a
    // ``setInterval`` with an undefined delay, which fires as fast as the
    // browser allows. An inline assignment cannot carry them: a strict
    // host script-src 'self' blocks inline code.
    function readConfig() {
        const el = document.getElementById("taskq-job-detail-config");
        if (!el) {
            throw new Error(
                "realtime.js: the #taskq-job-detail-config JSON island is missing",
            );
        }
        const config = JSON.parse(el.textContent);
        if (typeof config.basePath !== "string" || typeof config.pollIntervalMs !== "number") {
            throw new Error(
                "realtime.js: #taskq-job-detail-config must carry {basePath: string, pollIntervalMs: number}",
            );
        }
        return config;
    }

    const CONFIG = readConfig();
    const BASE = CONFIG.basePath;

    const MODE_LABELS = {
        realtime: "real-time mode",
        polling: "polling mode",
        "polling-degraded": "polling mode (Redis unavailable)",
    };

    let eventSource = null;
    let pollingActive = false;
    let pollingInterval = null;
    // The progress render state: the last sequence either feed accepted,
    // the fingerprint of the progress the timeline currently renders
    // (seeded from the server-rendered snapshot at boot), and the entry
    // node the render patches in place. The sequence cursor is the exact
    // decimal string, not a Number: JS numbers are IEEE doubles, exact
    // only up to 2^53, and a cursor that lost digits lets a seq the page
    // never rendered compare equal to the cursor and be dropped as a
    // duplicate (a frozen timeline, at a scale the progress_seq column's
    // bigint domain admits). Every comparison goes through BigInt; the
    // wire sources (the SSE Last-Event-ID and the progress_seq digits
    // inside the poll state endpoint's status-aware ETag) already carry
    // the exact decimal digits as strings.
    let lastSeenSeq = "0";
    let haveSeenSeq = false;
    // The last conditional-poll validator the page holds, kept as the opaque
    // quoted ETag the server sent ("<status>:<progress_seq>"). It is sent
    // back verbatim in If-None-Match so a status transition that leaves
    // progress_seq standing still still changes the validator and answers
    // 200; the sequence cursor above is derived separately from its digits.
    // Null until the server has told the page one (the template seeds it
    // from the server-rendered status and sequence when both are present).
    let lastEtag = null;
    let lastRenderedFingerprint = null;
    let renderedEntry = null;
    // True while a poll fetch is outstanding. A background tab that the
    // browser throttles (or a server that answers slowly) must never
    // stack overlapping conditional GETs: the tick that finds one in
    // flight skips itself, and the next interval fire - a suspended
    // tab's overdue fires are coalesced to one by the browser - catches
    // up with a single request.
    let pollInFlight = false;
    // Bumped whenever polling stops. A response that arrives after its
    // polling session ended (a mode flap, a stream reconnect) must not
    // clear a newer session's in-flight guard, overwrite the newer ETag,
    // or render its stale snapshot over fresher state.
    let pollGeneration = 0;
    let pollRequestGeneration = 0;
    let activePollController = null;
    let activePollTimeout = null;

    function getBadgeEl() {
        return document.querySelector(".taskq-badge");
    }

    function getProgressSection() {
        return document.getElementById("progress-section");
    }

    function currentMode() {
        const badge = getBadgeEl();
        return badge ? badge.getAttribute("data-mode") : null;
    }

    function setModeBadge(mode) {
        const badge = getBadgeEl();
        if (!badge) return;
        badge.setAttribute("data-mode", mode);
        badge.textContent = MODE_LABELS[mode] ?? mode;
    }

    // ---------------------------------------------------------------------------
    // Progress timeline rendering
    //
    // The render is update-in-place: the entry's nodes are built once and
    // every later tick patches only the nodes whose value changed, so a
    // repeated identical poll performs zero DOM writes. Rebuilding the
    // entry (or appending a fresh one) per tick is what made a
    // polling-degraded page flicker: each poll repainted the whole
    // section.
    // ---------------------------------------------------------------------------

    // The fields a progress snapshot carries. ``ts`` is rendered on the
    // meta line but excluded from the fingerprint below: the worker
    // re-flushes unchanged snapshots with a fresh timestamp, so
    // fingerprinting ts would re-render identical progress forever (the
    // polling flicker this machinery exists to stop).
    const PROGRESS_FIELDS = ["step", "percent", "detail", "data", "ts"];
    const FINGERPRINT_FIELDS = ["step", "percent", "detail", "data"];

    function progressState(evt) {
        const state = {};
        for (const field of PROGRESS_FIELDS) {
            if (Object.prototype.hasOwnProperty.call(evt, field) && evt[field] != null) {
                state[field] = evt[field];
            }
        }
        return state;
    }

    // Canonical JSON of the identity fields: key-order independent, ts
    // excluded. Equal fingerprints mean the timeline already shows this
    // progress and the tick must write nothing.
    //
    // The recursion is depth-capped: a state nested past the cap collapses
    // to a stable sentinel, so neither the canonicalize nor the
    // JSON.stringify below it can ever overflow the JS stack (RangeError)
    // on a poisoned state - the fingerprint machine must be the one part
    // of the page that cannot crash on its input. Past the cap, states
    // compare equal whatever their deeper content. The honest bound and
    // its cost: the cap (64) sits below what the worker accepts - orjson's
    // encoder stores states hundreds deep (the Python pins hold 200 and
    // refuse 600) - so a legal server-stored state can be deeper than the
    // cap, and a tick whose changes all land below it canonicalizes to the
    // same fingerprint as the tick before and is dropped as a duplicate.
    // The deep change renders only when a later tick also changes
    // something at or above the cap (step, percent, detail, or a shallower
    // data field); dedup itself stays sound (a repeated tick still writes
    // nothing). That bounded staleness on below-cap-only changes is the
    // accepted price for a fingerprint machine that cannot be crashed by
    // its input.
    const FINGERPRINT_MAX_DEPTH = 64;

    function progressFingerprint(state) {
        const identity = {};
        for (const field of FINGERPRINT_FIELDS) {
            if (Object.prototype.hasOwnProperty.call(state, field)) {
                identity[field] = state[field];
            }
        }
        if (Object.keys(identity).length === 0) return null;

        function canonicalize(value, depth) {
            if (depth > FINGERPRINT_MAX_DEPTH) return "…";
            if (Array.isArray(value)) return value.map((v) => canonicalize(v, depth + 1));
            if (value !== null && typeof value === "object") {
                return Object.fromEntries(
                    Object.keys(value)
                        .sort()
                        .map((key) => [key, canonicalize(value[key], depth + 1)]),
                );
            }
            return value;
        }

        return JSON.stringify(canonicalize(identity, 0));
    }

    // The single gate both feeds render through (the SSE stream and the
    // poll tick): a sequence that does not advance the cursor, an empty
    // state, and a state whose fingerprint the timeline already renders
    // are dropped before any DOM work, so a repeated identical poll
    // performs zero DOM writes.
    // The exact decimal-sequence gate: the cursor advances only on a
    // strictly greater sequence, compared as BigInt over the exact
    // digits (see the cursor declaration at the top). It accepts the wire
    // sources as they arrive: a quoted or bare "<status>:<progress_seq>"
    // ETag, a plain quoted or bare decimal ETag, and an SSE Last-Event-ID.
    // Non-decimal cursors advance nothing, the same drop a malformed frame
    // got under the Number-based gate. Zero is the empty initial cursor for
    // ordinary progress, but a terminal row can legitimately still carry
    // seq 0.
    function parseSeq(raw, allowZero = false) {
        let text = typeof raw === "string" ? raw : String(raw ?? "");
        if (/^".*"$/.test(text)) text = text.slice(1, -1);
        const match = /^(?:[A-Za-z_]+:)?(\d+)$/.exec(text);
        if (!match) return null;
        const normalized = match[1].replace(/^0+(?=\d)/, "");
        return normalized === "0" && !allowZero ? null : normalized;
    }

    // A terminal body from either feed is the delivery even when its seq
    // trails the cursor. SSE row snapshots carry no terminal payload flag, so
    // their event name supplies that signal. The lost-flush cut leaves the row
    // behind what the wire already carried (the flushes lagged the fanout, the
    // redispatched attempt re-seeded from the behind row and its terminal write
    // landed a small seq), the job is durably over, and no later seq ever
    // recovers the page - so terminal observation flags it, and the row renders
    // whatever the cursor says. The cursor never rewinds: the exemption
    // renders the row; it does not un-see the frames above it.
    function acceptProgress(seqRaw, rawState, terminal) {
        const seq = parseSeq(seqRaw, terminal);
        if (seq === null) return;
        if (haveSeenSeq && BigInt(seq) <= BigInt(lastSeenSeq)) {
            if (!terminal) return;
        } else {
            lastSeenSeq = seq;
            haveSeenSeq = true;
        }

        // Fail open on a fingerprint computation that itself fails: a
        // tick whose state cannot be fingerprinted must render (the
        // timeline shows the latest state) rather than freeze the page
        // behind a dropped exception. With the depth-capped canonicalize
        // above this is unreachable for JSON-parsed state; it exists so
        // the gate's own defect can never again take the timeline down.
        let fingerprint = null;
        try {
            fingerprint = progressFingerprint(progressState(rawState));
        } catch {
            fingerprint = null;
        }
        if (fingerprint === null || fingerprint === lastRenderedFingerprint) return;
        lastRenderedFingerprint = fingerprint;
        renderProgressEvent(progressState(rawState));
    }

    function buildProgressEntry() {
        // The same Tailwind classes the server template renders the
        // snapshot entry with (job_detail.html's progress block): a live
        // node built with different (or none) popped in unstyled the
        // moment the first event landed - an invisible bar where the
        // server-rendered page showed a visible track + fill.
        const entry = document.createElement("div");
        entry.className =
            "progress-event bg-slate-50 dark:bg-slate-800 border border-slate-200 dark:border-slate-700 rounded p-3";

        const barRow = document.createElement("div");
        barRow.className = "flex items-center gap-2 mb-2";

        const track = document.createElement("div");
        track.className = "flex-1 h-2 bg-slate-200 dark:bg-slate-700 rounded-full overflow-hidden";

        const bar = document.createElement("div");
        bar.className = "progress-bar h-full bg-blue-500 rounded-full";
        track.appendChild(bar);

        const percent = document.createElement("span");
        percent.className = "text-xs font-mono text-slate-500 dark:text-slate-400";

        barRow.appendChild(track);
        barRow.appendChild(percent);

        const meta = document.createElement("div");
        meta.className = "flex items-center gap-3 text-xs text-slate-500 dark:text-slate-400";

        const step = document.createElement("span");
        step.className = "font-medium text-slate-700 dark:text-slate-300";

        const detail = document.createElement("span");

        const ts = document.createElement("span");
        ts.className = "text-slate-400";

        meta.appendChild(step);
        meta.appendChild(detail);
        meta.appendChild(ts);

        entry.appendChild(barRow);
        entry.appendChild(meta);

        return { entry, bar, percent, step, detail, ts, dataWrap: null, dataPre: null };
    }

    // The data <pre>'s text: pretty-printed JSON, bounded by the same
    // depth cap the fingerprint uses - stringify on a poisoned deep state
    // would RangeError exactly where canonicalize could, so the
    // render degrades to a notice instead of throwing out of the tick.
    function stringifyDataBounded(data) {
        try {
            return JSON.stringify(data, null, 2);
        } catch {
            return "[data too deeply nested to render]";
        }
    }

    function renderProgressEvent(state) {
        const timeline = document.getElementById("progress-timeline");
        if (!timeline) return;

        if (!renderedEntry) {
            // First live render: replace the server-rendered snapshot. The
            // snapshot entry (or the "No progress recorded." placeholder)
            // is stale the moment a live event lands - appending next to it
            // showed the twin: the snapshot frozen at boot above the live
            // bar. Nothing is rebuilt afterwards; later ticks patch nodes.
            // No scrollIntoView, here or on any patch: the driver never
            // steals the viewport (a poll tick landing while the operator
            // reads the page must not yank the scroll position).
            if (typeof timeline.querySelectorAll === "function") {
                timeline.querySelectorAll(".progress-event").forEach(function (el) {
                    el.remove();
                });
            }
            renderedEntry = buildProgressEntry();
            timeline.appendChild(renderedEntry.entry);
        }

        // Update-in-place: assign a node only when its value changed, so a
        // changed field patches exactly its own node and an unchanged
        // field is never written at all.
        const percent = typeof state.percent === "number" ? state.percent : 0;
        const width = `${Math.min(100, Math.max(0, percent))}%`;
        if (renderedEntry.bar.style.width !== width) {
            renderedEntry.bar.style.width = width;
        }
        const percentText = `${percent}%`;
        if (renderedEntry.percent.textContent !== percentText) {
            renderedEntry.percent.textContent = percentText;
        }

        const stepText = state.step ?? "";
        if (renderedEntry.step.textContent !== stepText) {
            renderedEntry.step.textContent = stepText;
        }

        const detailText = state.detail ?? "";
        if (renderedEntry.detail.textContent !== detailText) {
            renderedEntry.detail.textContent = detailText;
        }

        const tsText = state.ts ? new Date(state.ts).toLocaleTimeString() : "";
        if (renderedEntry.ts.textContent !== tsText) {
            renderedEntry.ts.textContent = tsText;
        }

        const dataText = state.data == null
            ? null
            : typeof state.data === "string"
                ? state.data
                : stringifyDataBounded(state.data);
        if (dataText !== null && !renderedEntry.dataWrap) {
            const details = document.createElement("details");
            details.className = "mt-2";
            const summary = document.createElement("summary");
            summary.className = "text-xs text-slate-400 cursor-pointer hover:text-slate-600";
            summary.textContent = "data";
            const pre = document.createElement("pre");
            pre.className = "mt-1 p-2 bg-slate-100 dark:bg-slate-800 rounded text-xs overflow-x-auto";
            pre.style.whiteSpace = "pre-wrap";
            pre.style.wordBreak = "break-all";
            details.appendChild(summary);
            details.appendChild(pre);
            renderedEntry.entry.appendChild(details);
            renderedEntry.dataWrap = details;
            renderedEntry.dataPre = pre;
        }
        if (renderedEntry.dataWrap && renderedEntry.dataPre) {
            if (dataText === null) {
                renderedEntry.dataWrap.remove();
                renderedEntry.dataWrap = null;
                renderedEntry.dataPre = null;
            } else if (renderedEntry.dataPre.textContent !== dataText) {
                renderedEntry.dataPre.textContent = dataText;
            }
        }
    }

    // ---------------------------------------------------------------------------
    // Polling helpers (fetch-based; no htmx involvement)
    // ---------------------------------------------------------------------------

    const TERMINAL_STATUSES = new Set([
        "succeeded", "failed", "cancelled", "crashed", "abandoned",
    ]);
    // Bound stalled network and response-body reads as well as server work.
    const POLL_REQUEST_TIMEOUT_MS = 10_000;

    function startPolling() {
        if (pollingActive) return;
        const section = getProgressSection();
        if (!section) return;

        const jobId = section.getAttribute("data-job-id");
        if (!jobId) return;

        pollingInterval = setInterval(function () {
            if (!pollingActive) return;
            if (pollInFlight) return;
            pollInFlight = true;
            // Conditional GET: the request carries the opaque ETag the
            // page last received (or the template seeded), so a tick whose
            // status and progress sequence are unchanged is answered 304
            // and downloads no state at all. The fingerprint gate inside
            // acceptProgress is the second half of the same contract
            // server-side: an identical snapshot (a re-flushed state with a
            // bumped seq and a fresh ts) renders nothing; a changed snapshot
            // patches the rendered entry in place.
            const requestGeneration = pollGeneration;
            const requestId = ++pollRequestGeneration;
            const controller = new AbortController();
            const isCurrentRequest = function () {
                return requestGeneration === pollGeneration
                    && requestId === pollRequestGeneration;
            };
            let tickEtag = null;
            const requestOptions = { signal: controller.signal };
            if (lastEtag !== null) {
                requestOptions.headers = { "If-None-Match": lastEtag };
            }
            activePollController = controller;
            activePollTimeout = setTimeout(function () {
                if (!isCurrentRequest()) return;
                // Invalidate this response before aborting. Native fetch rejects
                // on abort, but the guard must also recover if a fetch/body
                // implementation ignores the signal and settles later.
                pollRequestGeneration += 1;
                pollInFlight = false;
                activePollController = null;
                activePollTimeout = null;
                controller.abort();
            }, POLL_REQUEST_TIMEOUT_MS);
            function releaseRequest() {
                if (isCurrentRequest()) {
                    clearTimeout(activePollTimeout);
                    activePollTimeout = null;
                    activePollController = null;
                    pollInFlight = false;
                }
            }
            fetch(`${BASE}/jobs/api/job/${jobId}/state`, requestOptions)
                .then(function (res) {
                    if (!isCurrentRequest()) return null;
                    if (res.status === 304) return null;
                    // The sequence cursor's exact source: the ETag
                    // header carries the status and the decimal digits
                    // the server compares, quoted, at any magnitude.
                    // body.progress_seq is a JS number (a double):
                    // above 2^53 it loses digits, so it is the
                    // fallback only, for a response with no ETag -
                    // precision-limited there, documented at the
                    // cursor declaration. Read off ``res`` here, then
                    // pass ``res.json()`` through untouched: the next
                    // .then receives the body whether json() answered
                    // with a promise (the browser) or the value itself
                    // (a stub), and a .then chained on json()'s return
                    // would throw on the plain-object shape.
                    tickEtag = res.headers && typeof res.headers.get === "function"
                        ? res.headers.get("ETag")
                        : null;
                    return res.json();
                })
                .then(function (body) {
                    if (!isCurrentRequest()) return;
                    releaseRequest();
                    if (!pollingActive || body === null) return;
                    if (tickEtag !== null) lastEtag = tickEtag;
                    acceptProgress(
                        tickEtag ?? body.progress_seq,
                        body.progress_state ?? {},
                        TERMINAL_STATUSES.has(body.status),
                    );
                    if (TERMINAL_STATUSES.has(body.status)) {
                        stopPolling();
                        // Polling can discover terminal state before the SSE
                        // stream does (for example on a faster poll cadence
                        // than heartbeat reconciliation or while SSE is
                        // reconnecting), so tear down both the poller and the
                        // stream here.
                        if (eventSource) {
                            eventSource.close();
                            eventSource = null;
                        }
                    }
                })
                .catch(function () {
                    releaseRequest();
                });
        }, CONFIG.pollIntervalMs);

        pollingActive = true;
        // A restart (the stream dropped) must not inherit a wedged guard
        // from a request the browser abandoned while the tab was
        // suspended: the first catch-up poll always fires, and the seq
        // gate absorbs any overlap with a genuinely stale response.
        pollInFlight = false;
    }

    function stopPolling() {
        pollGeneration += 1;
        pollRequestGeneration += 1;
        if (activePollTimeout !== null) {
            clearTimeout(activePollTimeout);
            activePollTimeout = null;
        }
        if (activePollController !== null) {
            activePollController.abort();
            activePollController = null;
        }
        if (pollingInterval !== null) {
            clearInterval(pollingInterval);
            pollingInterval = null;
        }
        pollingActive = false;
        pollInFlight = false;
    }

    // ---------------------------------------------------------------------------
    // EventSource (SSE) management
    // ---------------------------------------------------------------------------

    function openEventSource(jobId) {
        if (eventSource) {
            eventSource.close();
            eventSource = null;
        }

        const es = new EventSource(`${BASE}/jobs/api/job/${jobId}/progress/stream`);
        eventSource = es;

        function handleProgressMessage(rawEvent) {
            let evt;
            try {
                evt = JSON.parse(rawEvent.data);
            } catch {
                return;
            }
            // Same gate the poll uses: a reconnect replay with an
            // already-rendered fingerprint writes nothing. The
            // Last-Event-ID string is the exact cursor source (no Number
            // precision loss).
            const terminal = rawEvent.type === "terminal" || evt.terminal === true;
            acceptProgress(rawEvent.lastEventId, evt, terminal);
            if (terminal) {
                es.close();
                eventSource = null;
                stopPolling();
            }
        }

        es.addEventListener("progress", handleProgressMessage);
        es.addEventListener("terminal", handleProgressMessage);

        es.addEventListener("done", function () {
            es.close();
            eventSource = null;
            stopPolling();
        });

        es.addEventListener("open", function () {
            // The stream is live again after a reconnect: the poll that
            // bridged the gap stands down.
            stopPolling();
        });

        es.addEventListener("error", function () {
            // Polling is a first-class mode, and the badge stays calm: a
            // dropped stream is not an outage announcement, so the badge
            // does not flip here. EventSource reconnects with
            // Last-Event-ID on its own; polling keeps the data fresh in
            // the meantime; the periodic probe (/sse/mode, the only
            // authority on Redis health) owns every badge transition.
            startPolling();
        });
    }

    // ---------------------------------------------------------------------------
    // Periodic Redis health check
    // ---------------------------------------------------------------------------

    function checkRedisHealth() {
        fetch(`${BASE}/sse/mode`)
            .then(function (res) {
                return res.json();
            })
            .then(function (body) {
                const wantRealtime = Boolean(body.realtime);
                const mode = currentMode();

                if (mode === "realtime" && !wantRealtime) {
                    setModeBadge("polling-degraded");
                    if (eventSource) {
                        eventSource.close();
                        eventSource = null;
                    }
                    startPolling();
                    return;
                }

                if (mode !== "realtime" && wantRealtime) {
                    setModeBadge("realtime");
                    stopPolling();
                    const section = getProgressSection();
                    const jobId = section
                        ? section.getAttribute("data-job-id")
                        : null;
                    if (jobId) {
                        openEventSource(jobId);
                    }
                }
            })
            .catch(function () {
                // Health check failure is non-fatal; remain in current mode.
            });
    }

    // ---------------------------------------------------------------------------
    // Bootstrap
    // ---------------------------------------------------------------------------

    document.addEventListener("DOMContentLoaded", function () {
        const badge = getBadgeEl();
        const section = getProgressSection();

        if (!badge || !section) return;

        const mode = badge.getAttribute("data-mode");
        const jobId = section.getAttribute("data-job-id");

        // Seed the dedup cursor and the conditional-poll validator from the
        // server-rendered snapshot: the template already shows this progress,
        // so a poll that returns the same state (the common idle case) must
        // write nothing at all, not even once. The sequence attribute is the
        // exact decimal string; the status attribute, when present, lets the
        // first poll carry the exact server ETag shape.
        const initialSeq = parseSeq(section.getAttribute("data-progress-seq"), true);
        if (initialSeq !== null) {
            lastSeenSeq = initialSeq;
            haveSeenSeq = true;
            const initialStatus = section.getAttribute("data-progress-status");
            if (initialStatus) {
                lastEtag = `"${initialStatus}:${initialSeq}"`;
            }
        }
        try {
            lastRenderedFingerprint = progressFingerprint(
                progressState(JSON.parse(section.getAttribute("data-progress-state") ?? "{}")),
            );
        } catch {
            lastRenderedFingerprint = null;
        }

        if (mode === "realtime" && jobId) {
            openEventSource(jobId);
        } else {
            startPolling();
        }

        setInterval(checkRedisHealth, 30000);
    });
})();
