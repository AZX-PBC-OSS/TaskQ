/* The workflow-run page's live machinery: render-once SVG +
 * data-node-key patches + the SSE revisioned-snapshot feed + the node
 * panel (with the node I/O) + the Resolve form + the rerun forms'
 * confirm dialogs + the node table's live patch. The conventions are
 * the admin's own: no bundler, no React, no CDN — mermaid is vendored
 * beside alpine/htmx/lucide for the same air-gapped-ops reason.
 *
 * The state contract (pinned by the tests):
 * - every frame is a revisioned full snapshot; a frame with seq <= the
 *   cursor is dropped (stale never overwrites fresh);
 * - the reconnect (EventSource auto-reconnect sends Last-Event-ID)
 *   resumes the cursor; the next frame carries the whole state, so a
 *   killed connection cannot strand the page;
 * - every async surface has a defined loading, empty, and error state —
 *   a blank region that reads as a healthy zero is a defect.
 */
(function () {
  "use strict";

  var bootEl = document.getElementById("wf-boot");
  var graphHost = document.getElementById("wf-graph-host");
  if (!bootEl || !graphHost) return;
  var boot = JSON.parse(bootEl.textContent);
  // every URL this script builds rides the mounted prefix the server stamped into
  // the boot JSON — a relative "api/runs/…" from a page at
  // {base_path}/workflows/{id} resolves to {base_path}/workflows/api/runs/…
  // and 404s.
  var BASE = boot.basePath || "";

  // ── the status chips' source (the one map — _base.html renders the
  // inert #taskq-status-classes JSON island; the node table's live patch
  // derives its classes from the same map) ──
  var statusClasses = JSON.parse(
    document.getElementById("taskq-status-classes").textContent
  );

  // ── the state classes (the legend declares them; the CSS fills them) ──
  var STATUS_CLASSES = [
    "wf-st-pending", "wf-st-scheduled", "wf-st-running", "wf-st-succeeded",
    "wf-st-failed", "wf-st-cancelled", "wf-st-crashed", "wf-st-abandoned",
    "wf-st-skipped"
  ];

  // ── render once, patch forever ────────────────────────────────────────
  // mermaid's DOM ids renumber on any topology change (the dragon P2
  // pinned: probe1_id_stability) — bindSvg parses the ids once, stamps
  // data-node-key, and nothing ever re-renders.
  function bindSvg(svg) {
    var byKey = {};
    svg.querySelectorAll("g.node").forEach(function (g) {
      var id = g.id || "";
      // mermaid v11 ids: flowchart-<key>-<n> (the number shifts on
      // topology change; the key is the stable half).
      var m = id.match(/^flowchart-(.+?)-\d+$/);
      if (!m) return;
      var key = m[1];
      g.setAttribute("data-node-key", key);
      g.setAttribute("tabindex", "0");
      g.setAttribute("role", "button");
      g.setAttribute("aria-label", "node " + key + " — open detail");
      byKey[key] = g;
    });
    // the bare-<path> hexagon (P2's pin 4): the collapsed map node renders its
    // shape as a bare path — the state fill must target path too, not only
    // rect/polygon.
    Object.keys(byKey).forEach(function (key) {
      paintNode(key, keyState(key));
    });
    return byKey;
  }

  function keyState(key) {
    var state = boot.state || { nodes: [] };
    var nodes = state.nodes || [];
    for (var i = 0; i < nodes.length; i++) {
      if (nodes[i].key === key) return nodes[i];
    }
    return null;
  }

  function paintNode(key, node) {
    paintRow(key, node);
    // the row's step key is attacker-controlled (a poisoned row key with a quote or
    // backslash in it made this querySelector throw — a SyntaxError inside
    // applySnapshot's patch loop that blinded every later frame of the run's
    // live updates). CSS.escape makes any key a legal attribute-selector
    // value; no key can throw here.
    var g = graphHost.querySelector('[data-node-key="' + CSS.escape(key) + '"]');
    if (!g || !node) return;
    STATUS_CLASSES.forEach(function (c) { g.classList.remove(c); });
    // a space-bearing status (a hostile row) made classList.add throw
    // (InvalidCharacterError) — the same live-update blinding. The class is
    // the legend's closed vocabulary: anything outside it paints as pending,
    // exactly the server's own status_class default.
    var cls = node.hold ? "wf-st-held" : "wf-st-" + node.status;
    if (cls !== "wf-st-held" && STATUS_CLASSES.indexOf(cls) < 0) cls = "wf-st-pending";
    g.classList.add(cls);
    var counter = g.querySelector(".wf-counter");
    if (node.map_children > 0) {
      if (!counter) {
        counter = document.createElement("span");
        counter.className = "wf-counter";
        g.appendChild(counter);
      }
      counter.textContent = node.map_done + "/" + node.map_children;
    } else if (counter) {
      counter.remove();
    }
  }

  // ── the retry affordance's live form (the affordance tracks the
  // row's state, never the page load — a node that arrives at failed
  // while you watch gains the form; one that leaves it loses the form).
  // The form mirrors the server-rendered one exactly: native POST, the
  // stamped CSRF field, the reason, the confirm guard. ─────────────────
  function retryForm(key) {
    var table = document.querySelector('[data-wf="node-table"]');
    var token = table ? table.getAttribute("data-csrf") || "" : "";
    var runId = boot.state ? boot.state.run_id : boot.runId;
    var form = document.createElement("form");
    form.method = "post";
    form.className = "m-0";
    form.setAttribute("data-wf-form", "rerun-node");
    form.setAttribute(
      "data-confirm",
      "Retry node " + key +
        "? Its failed attempt re-opens (the attempt ordinal continues) and its blocked downstream clears; the audit trail records the retry."
    );
    form.action =
      BASE + "/api/runs/" + runId + "/nodes/" + encodeURIComponent(key) + "/retry";
    var csrf = document.createElement("input");
    csrf.type = "hidden";
    csrf.name = "csrf_token";
    csrf.value = token;
    var reason = document.createElement("input");
    reason.type = "hidden";
    reason.name = "reason";
    reason.value = "node retry from the admin run page";
    var btn = document.createElement("button");
    btn.type = "submit";
    btn.className = "px-2 py-1 rounded bg-blue-600 text-white text-xs hover:bg-blue-700";
    btn.textContent = "Retry";
    form.appendChild(csrf);
    form.appendChild(reason);
    form.appendChild(btn);
    // the confirm guard (the same contract the load-time forms carry — the submit
    // stays native, the 303 redirect + the refusal banner land the defined
    // state with or without this script).
    form.addEventListener("submit", function (ev) {
      if (!window.confirm(form.getAttribute("data-confirm"))) ev.preventDefault();
    });
    return form;
  }

  // ── the node table's live patch (the graph's second renderer — the
  // same snapshot patches both, so they cannot disagree) ────────────────
  function paintRow(key, node) {
    // the row key is attacker-controlled — CSS.escape before it touches a selector.
    var row = document.querySelector('[data-wf-node-row="' + CSS.escape(key) + '"]');
    if (!row || !node) return;
    var chip = row.querySelector('[data-wf-node-chip]');
    if (chip) {
      // an unknown status paints as pending — the server's own status_class default
      // (and the chip map's).
      var cls = statusClasses.chip[node.status] || statusClasses.chip.pending;
      chip.className = statusClasses.badgeBase + cls;
      chip.textContent = node.status;
    }
    var mapCell = row.querySelector('[data-wf-node-map]');
    if (mapCell && typeof node.map_children === "number") {
      mapCell.textContent = node.map_children > 0 ? (node.map_done || 0) + "/" + node.map_children : "—";
    }
    var holdCell = row.querySelector('[data-wf-node-hold]');
    if (holdCell) {
      if (node.hold) {
        holdCell.textContent = "⏳ held";
        holdCell.setAttribute("data-wf-held", "1");
      } else if (holdCell.getAttribute("data-wf-held") === "1") {
        // A hold we painted clearing: back to the plain dash. A static
        // join-wait text is never overwritten (the frame carries no
        // join-wait fact — the snapshot's row said it already).
        holdCell.textContent = "—";
        holdCell.removeAttribute("data-wf-held");
      }
    }
    // the frame carries the row's bounded error class — the cell patches live (the
    // red: a node that failed while you watched showed its class only after
    // a reload).
    var errCell = row.querySelector('[data-wf-node-error]');
    if (errCell) {
      if (node.error_class) {
        errCell.textContent = node.error_class;
        errCell.classList.add("text-red-600", "dark:text-red-400");
      } else {
        errCell.textContent = "—";
        errCell.classList.remove("text-red-600", "dark:text-red-400");
      }
    }
    var decisionCell = row.querySelector('[data-wf-node-decisions]');
    if (decisionCell) {
      var decisionLines = [];
      if (node.blocking_reason) decisionLines.push("blocking_reason: " + node.blocking_reason);
      if (node.wf_route) decisionLines.push("wf_route: " + JSON.stringify(node.wf_route));
      if (node.wf_skip) decisionLines.push("wf_skip: " + JSON.stringify(node.wf_skip));
      if (node.wf_exit) decisionLines.push("wf_exit: " + JSON.stringify(node.wf_exit));
      if (node.wf_loop_outcome) {
        decisionLines.push("wf_loop_outcome: " + JSON.stringify(node.wf_loop_outcome));
      }
      decisionCell.textContent = decisionLines.length ? decisionLines.join(" ") : "-";
    }
    // the node's chip cell (one query — the deferral line's and the deadline line's
    // shared anchor).
    var chipEl = row.querySelector('[data-wf-node-chip]');
    // the frame carries the label — the row's truth (the deferral stamp's own
    // discriminator), so a node that arrives at the snoozed state while you
    // watch gains the line, and one that moves on (the re-claim, a later
    // ladder repend — never a live deferral) loses it. Mirrors the retry
    // affordance's live add/remove.
    var deferLine = row.querySelector('[data-wf-node-deferral]');
    if (node.deferral_label) {
      if (!deferLine) {
        if (chipEl) {
          deferLine = document.createElement("div");
          deferLine.setAttribute("data-wf-node-deferral", "1");
          deferLine.className = "mt-1 text-xs text-amber-700 dark:text-amber-300";
          chipEl.parentNode.appendChild(deferLine);
        }
      }
      if (deferLine) deferLine.textContent = node.deferral_label;
    } else if (deferLine) {
      deferLine.remove();
    }
    // the frame carries the label — the bound where declared + the running face's
    // reality (the time left, or the expiry's age). A node whose row carries
    // no bound renders no line (an undeclared row reads as the unbounded
    // face it is). Same live add/remove as the deferral line.
    var deadlineLine = row.querySelector('[data-wf-node-deadline]');
    if (node.deadline_label) {
      if (!deadlineLine) {
        if (chipEl) {
          deadlineLine = document.createElement("div");
          deadlineLine.setAttribute("data-wf-node-deadline", "1");
          deadlineLine.className = "mt-1 text-xs text-slate-500 dark:text-slate-400";
          chipEl.parentNode.appendChild(deadlineLine);
        }
      }
      if (deadlineLine) deadlineLine.textContent = node.deadline_label;
    } else if (deadlineLine) {
      deadlineLine.remove();
    }
    // a failed row carries the retry form; a row that leaves failed reverts to the
    // dash. Only rows the actions column renders participate (the cell hook
    // exists only on an actions-enabled deployment).
    var actionsCell = row.querySelector('[data-wf-node-actions]');
    if (actionsCell) {
      var staleForm = actionsCell.querySelector('[data-wf-form="rerun-node"]');
      if (node.status === "failed" && !staleForm && tableHasCsrf()) {
        actionsCell.textContent = "";
        actionsCell.appendChild(retryForm(key));
      } else if (node.status !== "failed" && staleForm) {
        actionsCell.textContent = "—";
      }
    }
  }

  function tableHasCsrf() {
    var table = document.querySelector('[data-wf="node-table"]');
    return !!(table && table.getAttribute("data-csrf"));
  }

  // ── the SSE feed ──────────────────────────────────────────────────────
  var streamStateEl = document.querySelector('[data-wf="stream-state"]');
  var derivedEl = document.querySelector('[data-wf="derived-status"]');

  function setStreamState(state, text) {
    if (!streamStateEl) return;
    streamStateEl.setAttribute("data-stream-state", state);
    streamStateEl.textContent = text;
  }

  function applySnapshot(state) {
    // a stale frame never overwrites a fresh one.
    var cursor = window.__wfSeq || 0;
    if (state.seq <= cursor) return;
    window.__wfSeq = state.seq;
    boot.state = state;
    if (derivedEl) derivedEl.textContent = state.status;
    // the frame carries the sum across sources; the header's font-mono span patches
    // with it (absent element or absent field = no-op).
    var mapEl = document.querySelector('[data-wf="map-counter"]');
    if (mapEl && typeof state.map_children === "number") {
      mapEl.textContent = (state.map_done || 0) + "/" + state.map_children;
    }
    (state.nodes || []).forEach(function (node) { paintNode(node.key, node); });
  }

  function connect() {
    if (!window.EventSource) {
      // The no-JS-live story, stated where it lands: the snapshot above
      // is the whole no-JS surface; polling is not invented here.
      setStreamState("static", "live stream unavailable — this snapshot is from page load");
      return;
    }
    var es = new EventSource(boot.streamUrl);
    es.addEventListener("run_state", function (ev) {
      var state = JSON.parse(ev.data);
      if (state.status === "uninstalled") {
        setStreamState("error", state.detail);
        es.close();
        return;
      }
      setStreamState("live", "live (seq " + state.seq + ")");
      applySnapshot(state);
    });
    es.onerror = function () {
      // The defined error state: say the stream is down; EventSource
      // reconnects itself and the cursor rides Last-Event-ID.
      setStreamState("reconnecting", "reconnecting…");
    };
  }

  // ── the node panel (one delegated listener; loading/empty/error) ─────
  var panel = document.getElementById("wf-panel");
  var panelHeading = panel ? panel.querySelector('[data-panel="heading"]') : null;
  var panelStatus = panel ? panel.querySelector('[data-panel="status"]') : null;
  var panelLoading = panel ? panel.querySelector('[data-panel="loading"]') : null;
  var panelError = panel ? panel.querySelector('[data-panel="error"]') : null;
  var panelBody = panel ? panel.querySelector('[data-panel="body"]') : null;
  var panelJobLink = panel ? panel.querySelector('[data-panel="job-link"]') : null;
  var panelRequestSeq = 0;
  var lastPanelTrigger = null;
  var forkFormSeq = 0;

  function announcePanelStatus(text) {
    if (panelStatus) panelStatus.textContent = text;
  }

  function formatNodeLabel(key, mapIndex) {
    return key + (mapIndex !== null && mapIndex !== undefined ? " #" + mapIndex : "");
  }

  function buildPanelUrl(key, mapIndex, decisionsCursor, decisionsOnly) {
    var url = boot.streamUrl.replace(/stream$/, "") + "nodes/" + encodeURIComponent(key);
    var params = [];
    if (mapIndex !== undefined && mapIndex !== null) {
      params.push("map_index=" + encodeURIComponent(mapIndex));
    }
    if (decisionsCursor !== undefined && decisionsCursor !== null && decisionsCursor !== "") {
      params.push("decisions_cursor=" + encodeURIComponent(decisionsCursor));
    }
    if (decisionsOnly) {
      params.push("decisions_only=1");
    }
    return params.length ? url + "?" + params.join("&") : url;
  }

  function openPanel(key, mapIndex) {
    if (!panel) return;
    if (document.activeElement && !panel.contains(document.activeElement)) {
      lastPanelTrigger = document.activeElement;
    }
    var requestSeq = ++panelRequestSeq;
    panel.classList.remove("hidden");
    panelLoading.classList.remove("hidden");
    panelError.classList.add("hidden");
    panelBody.classList.add("hidden");
    if (panelJobLink) panelJobLink.classList.add("hidden");
    var ioHost = panel.querySelector('[data-panel="io"]');
    if (ioHost) ioHost.classList.add("hidden");
    var state = keyState(key);
    if (state === null) {
      // a node the rows do not carry (e.g. a fired map child clicked in a stale view)
      // — say it, never a blank panel.
      showPanelError("No row for node " + key + " — the run's node rows are the panel's source (source: jobs by metadata.flow_id).");
      return;
    }
    announcePanelStatus("Loading node " + formatNodeLabel(key, mapIndex) + "…");
    var url = buildPanelUrl(key, mapIndex, null, false);
    var t0 = performance.now();
    fetch(url)
      .then(function (r) {
        if (!r.ok) throw new Error("HTTP " + r.status);
        return r.json();
      })
      .then(function (data) {
        if (requestSeq !== panelRequestSeq) return;
        window.__wfPanelLatencyMs = performance.now() - t0; // the latency band's probe
        renderPanel(data, requestSeq);
      })
      .catch(function (err) {
        if (requestSeq !== panelRequestSeq) return;
        showPanelError("The panel's read failed: " + err.message + " — retry by clicking the node again.");
      });
  }

  function renderPanel(data, requestSeq) {
    panelLoading.classList.add("hidden");
    panelBody.classList.remove("hidden");
    renderIo(data.io);
    var label = formatNodeLabel(data.key, data.map_index);
    // The key span lives in the panel's heading, outside panelBody.
    panel.querySelector('[data-panel="key"]').textContent = label;
    if (panelJobLink && data.job_id) {
      panelJobLink.href = BASE + "/jobs/" + encodeURIComponent(data.job_id);
      panelJobLink.textContent = "job " + data.job_id.slice(0, 8);
      panelJobLink.classList.remove("hidden");
    }
    var lines = [
      "status: " + data.status,
      "attempt: " + data.attempt + "/" + data.max_attempts + (data.retry_kind ? " (" + data.retry_kind + ")" : ""),
      data.trace_id ? "trace: " + data.trace_id : null,
      data.cache_hit ? "cache_hit: the body did NOT run — an earlier run's cached result was delivered (producing run " + (data.cache_hit.run_id || "?") + ")" : null,
      data.error_class ? "error: " + data.error_class + " — " + (data.error_message || "") : null,
      data.parent ? "upstream hop: " + data.parent.step_key + " (" + data.parent.status + ")" : null,
      data.blocking_reason ? "blocking_reason: " + data.blocking_reason : null,
      data.wf_route ? "wf_route: " + JSON.stringify(data.wf_route) : null,
      data.wf_skip ? "wf_skip: " + JSON.stringify(data.wf_skip) : null,
      data.wf_exit ? "wf_exit: " + JSON.stringify(data.wf_exit) : null,
      data.wf_loop_outcome ? "wf_loop_outcome: " + JSON.stringify(data.wf_loop_outcome) : null,
      "created: " + (data.created_at || "—"),
      "started: " + (data.started_at || "—"),
      "finished: " + (data.finished_at || "—")
    ].filter(Boolean);
    panelBody.innerHTML = "";
    lines.forEach(function (line) {
      var div = document.createElement("div");
      div.textContent = line;
      panelBody.appendChild(div);
    });
    var children = data.children || [];
    if (children.length) {
      // One keyboard-accessible button per child, in map order: the operator
      // watches one child's story (its attempt ladder) by (step, map_index).
      // The server caps the rows and carries the total; the overflow note
      // names the rest.
      var h = document.createElement("div");
      h.className = "font-semibold mt-2";
      var total = typeof data.children_total === "number" ? data.children_total : children.length;
      h.textContent = "map children (" + total + ")";
      panelBody.appendChild(h);
      children.forEach(function (c) {
        var btn = document.createElement("button");
        btn.type = "button";
        btn.className = "block text-left font-mono text-xs hover:underline text-blue-600 dark:text-blue-400 rounded focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500";
        btn.setAttribute("data-panel-map-child", String(c.map_index));
        btn.textContent = "#" + c.map_index + "  " + c.status + "  attempt " + c.attempt + "/" + c.max_attempts + (c.error_class ? "  " + c.error_class : "");
        btn.addEventListener("click", function () { openPanel(data.key, c.map_index); });
        panelBody.appendChild(btn);
      });
      var more = total - children.length;
      if (more > 0) {
        var moreDiv = document.createElement("div");
        moreDiv.className = "text-xs text-slate-500 dark:text-slate-400 mt-1";
        // the full panel URL with the query param in place (the same shape openPanel
        // fetches) — an operator pastes it and swaps <n> for the child's map
        // index; no input machinery is built for the rare overflow read.
        var panelUrl =
          boot.streamUrl.replace(/stream$/, "") +
          "nodes/" +
          encodeURIComponent(data.key) +
          "?map_index=<n>";
        moreDiv.textContent = "… " + more + " more children not shown (total " + total +
          ") — open a child's panel by its map index: " + panelUrl;
        panelBody.appendChild(moreDiv);
      }
    }
    var timeline = (data.timeline || []).map(function (t) {
      return t.created_at + "  " + t.status + (t.error_class ? "  " + t.error_class : "");
    });
    if (timeline.length) {
      var h2 = document.createElement("div");
      h2.className = "font-semibold mt-2";
      h2.textContent = "attempt ledger";
      panelBody.appendChild(h2);
      timeline.forEach(function (line) {
        var div = document.createElement("div");
        div.className = "font-mono text-xs";
        div.textContent = line;
        panelBody.appendChild(div);
      });
    }
    renderUpstream(data.upstream, data.upstream_total);
    renderDecisions(data, requestSeq);
    renderForkForm(data);
    announcePanelStatus("Loaded node " + label + " (" + data.status + ").");
    if (panelHeading && panelHeading.focus) panelHeading.focus();
  }

  function appendPanelBlock(title, bodyText) {
    var heading = document.createElement("div");
    heading.className = "font-semibold mt-2";
    heading.textContent = title;
    panelBody.appendChild(heading);
    if (bodyText !== null && bodyText !== undefined) {
      var pre = document.createElement("pre");
      pre.className = "text-xs bg-slate-50 dark:bg-slate-800 p-2 rounded overflow-x-auto";
      pre.tabIndex = 0;
      pre.textContent = bodyText;
      panelBody.appendChild(pre);
    }
    return heading;
  }

  function omittedReasonText(reason, status) {
    if (reason === "not_succeeded") return "parent status is " + (status || "unknown") + " (not succeeded)";
    if (reason === "result_expired") return "the parent result is no longer stored (expired or pruned)";
    if (reason === "budget_exceeded") return "the parent result exceeds the display budget";
    if (reason === "parent_limit") return "beyond the parent display limit";
    return String(reason || "omitted");
  }

  function renderUpstream(upstream, upstreamTotal) {
    var list = Array.isArray(upstream) ? upstream : [];
    var total = typeof upstreamTotal === "number" ? upstreamTotal : list.length;
    if (!list.length && total <= 0) return;
    appendPanelBlock("upstream parent inputs (" + total + ")", null);
    list.forEach(function (parent) {
      var label = "parent " + parent.step_key +
        (parent.map_index !== null && parent.map_index !== undefined ? " #" + parent.map_index : "") +
        " (" + parent.status + ")";
      if (parent.omitted_reason) {
        var omitted = document.createElement("div");
        omitted.className = "text-xs text-amber-700 dark:text-amber-300";
        omitted.setAttribute("data-wf-upstream-omitted", parent.omitted_reason);
        omitted.textContent = label + " (omitted: " + omittedReasonText(parent.omitted_reason, parent.status) + ")";
        panelBody.appendChild(omitted);
        return;
      }
      var body = JSON.stringify(parent.value, null, 2);
      if (parent.note) body += "\n" + parent.note;
      appendPanelBlock(label, body);
    });
    var hiddenUpstream = total - list.length;
    if (hiddenUpstream > 0) {
      var omittedSummary = document.createElement("div");
      omittedSummary.className = "text-xs text-slate-500 dark:text-slate-400 mt-1";
      omittedSummary.setAttribute("data-panel-upstream-truncated", "1");
      omittedSummary.textContent =
        hiddenUpstream + " additional upstream parent inputs omitted (total " + total + ").";
      panelBody.appendChild(omittedSummary);
    }
  }

  function appendDecisionRows(container, decisions) {
    var firstRow = null;
    decisions.forEach(function (decision) {
      var iterPart =
        decision.iteration !== null && decision.iteration !== undefined
          ? " iter " + decision.iteration
          : "";
      var parts = [
        (decision.occurred_at || "") + " " + (decision.origin || "") + iterPart + " " +
          decision.name + "=" + decision.outcome
      ];
      if (decision.reason) parts.push("reason: " + decision.reason);
      if (decision.alternatives && decision.alternatives.length) {
        parts.push("alternatives: " + decision.alternatives.join(", "));
      }
      if (decision.correlation_key) parts.push("correlation: " + decision.correlation_key);
      if (decision.data !== null && decision.data !== undefined) {
        parts.push("data: " + JSON.stringify(decision.data));
      }
      var row = document.createElement("div");
      row.className = "font-mono text-xs whitespace-pre-wrap focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500 rounded";
      row.tabIndex = -1;
      row.setAttribute("data-wf-decision", decision.name);
      row.textContent = parts.join(" | ");
      container.appendChild(row);
      if (!firstRow) firstRow = row;
    });
    return firstRow;
  }

  function renderDecisions(data, requestSeq) {
    var decisions = Array.isArray(data.decisions) ? data.decisions : [];
    var possiblyPruned = Boolean(data.decisions_possibly_pruned);
    var truncated = Boolean(data.decisions_truncated);
    var currentCursor = data.decisions_next_cursor || null;
    var prunedNote = null;

    function ensurePrunedNote() {
      if (prunedNote) return;
      prunedNote = document.createElement("div");
      prunedNote.className = "text-xs text-amber-700 dark:text-amber-300 mt-2";
      prunedNote.setAttribute("data-panel-decisions-pruned", "1");
      prunedNote.textContent = "Earlier decisions may have been pruned by event retention.";
      panelBody.appendChild(prunedNote);
    }

    if (possiblyPruned) ensurePrunedNote();
    if (!decisions.length) return;
    var renderedCount = decisions.length;
    var heading = appendPanelBlock("decisions (" + renderedCount + ")", null);
    heading.tabIndex = -1;
    var listHost = document.createElement("div");
    listHost.setAttribute("data-panel-decisions-list", "1");
    panelBody.appendChild(listHost);
    appendDecisionRows(listHost, decisions);

    var footer = document.createElement("div");
    footer.className = "text-xs text-slate-500 dark:text-slate-400 mt-1 flex flex-wrap items-center gap-2";
    footer.setAttribute("data-panel-decisions-footer", "1");
    panelBody.appendChild(footer);

    var summary = document.createElement("span");
    summary.setAttribute("data-panel-decisions-truncated", "1");
    footer.appendChild(summary);

    var btn = document.createElement("button");
    btn.type = "button";
    btn.className = "text-xs text-blue-600 dark:text-blue-400 hover:underline rounded focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500";
    btn.setAttribute("data-panel-decisions-more", "1");
    btn.textContent = "Load more decisions";
    footer.appendChild(btn);

    var errSpan = document.createElement("span");
    errSpan.className = "hidden text-red-600 dark:text-red-400";
    errSpan.setAttribute("role", "alert");
    footer.appendChild(errSpan);

    function syncFooter(isTruncated, cursor) {
      currentCursor = cursor || null;
      if (!isTruncated) {
        footer.classList.add("hidden");
        btn.classList.add("hidden");
        summary.textContent = "";
        return;
      }
      footer.classList.remove("hidden");
      summary.textContent = "More decisions are recorded; showing the first " + renderedCount + ".";
      if (currentCursor) {
        btn.classList.remove("hidden");
        btn.disabled = false;
        btn.textContent = "Load more decisions";
      } else {
        btn.classList.add("hidden");
      }
    }

    btn.addEventListener("click", function () {
      if (!currentCursor) return;
      btn.disabled = true;
      btn.textContent = "Loading…";
      errSpan.classList.add("hidden");
      errSpan.textContent = "";
      fetch(buildPanelUrl(data.key, data.map_index, currentCursor, true))
        .then(function (r) {
          if (!r.ok) throw new Error("HTTP " + r.status);
          return r.json();
        })
        .then(function (nextData) {
          if (requestSeq !== panelRequestSeq) return;
          if (nextData.decisions_possibly_pruned) ensurePrunedNote();
          var moreDecisions = Array.isArray(nextData.decisions) ? nextData.decisions : [];
          var firstNewRow = appendDecisionRows(listHost, moreDecisions);
          renderedCount += moreDecisions.length;
          heading.textContent = "decisions (" + renderedCount + ")";
          var hasMore = Boolean(nextData.decisions_truncated);
          var nextCur = nextData.decisions_next_cursor || null;
          syncFooter(hasMore, nextCur);
          announcePanelStatus(
            "Loaded " + moreDecisions.length + " more decisions; showing " + renderedCount + "."
          );
          if (hasMore && nextCur) {
            if (btn.focus) btn.focus();
          } else if (firstNewRow && firstNewRow.focus) {
            firstNewRow.focus();
          } else if (heading.focus) {
            heading.focus();
          }
        })
        .catch(function (err) {
          if (requestSeq !== panelRequestSeq) return;
          btn.disabled = false;
          btn.textContent = "Load more decisions";
          errSpan.textContent = "Could not load more decisions: " + err.message;
          errSpan.classList.remove("hidden");
          if (btn.focus) btn.focus();
        });
    });

    syncFooter(truncated, currentCursor);
  }

  // -- the manual override + fork affordance (succeeded whole steps only,
  // when actions and mounted definitions are configured) ----------------

  // A cryptographically random per-render nonce: retries after a dropped
  // response reuse the same key (so the server adopts the same fork run),
  // while an edit or a completed attempt rotates to a fresh one.
  function newForkIdempotencyKey() {
    if (window.crypto && typeof window.crypto.randomUUID === "function") {
      return window.crypto.randomUUID();
    }
    var bytes = new Uint8Array(16);
    window.crypto.getRandomValues(bytes);
    var hex = "";
    for (var i = 0; i < bytes.length; i++) {
      hex += ("0" + bytes[i].toString(16)).slice(-2);
    }
    return hex;
  }

  function renderForkForm(data) {
    if (!data.can_fork || !tableHasCsrf()) return;
    var runId = boot.state ? boot.state.run_id : boot.runId;
    var seq = ++forkFormSeq;
    var overrideId = "wf-fork-override-" + seq;
    var reasonId = "wf-fork-reason-" + seq;
    var errorId = "wf-fork-error-" + seq;
    var prefillNoteId = "wf-fork-prefill-note-" + seq;
    var idempotencyKey = newForkIdempotencyKey();
    var table = document.querySelector('[data-wf="node-table"]');
    var token = table ? table.getAttribute("data-csrf") || "" : "";

    var section = document.createElement("div");
    section.className = "mt-2 border-t border-slate-100 dark:border-slate-800 pt-2";
    section.setAttribute("data-panel-fork", "1");

    var heading = document.createElement("div");
    heading.className = "font-semibold";
    heading.textContent = "Manual override and fork";
    section.appendChild(heading);

    var form = document.createElement("form");
    form.method = "post";
    form.action =
      BASE + "/api/runs/" + runId + "/nodes/" + encodeURIComponent(data.key) + "/fork";
    form.setAttribute("data-wf-form", "fork-node");
    form.className = "mt-1 space-y-2";

    var overrideLabel = document.createElement("label");
    overrideLabel.className = "block text-xs font-medium";
    overrideLabel.htmlFor = overrideId;
    overrideLabel.textContent = "Override result (JSON)";
    form.appendChild(overrideLabel);

    var textarea = document.createElement("textarea");
    textarea.id = overrideId;
    textarea.name = "override";
    textarea.rows = 4;
    textarea.required = true;
    textarea.className = "font-mono text-xs w-full border rounded p-2 dark:bg-slate-800";
    var result = data.io && data.io.result;
    var prefillable =
      result &&
      !result.truncated &&
      !result.value_truncated &&
      !result.redacted &&
      typeof result.text === "string" &&
      result.text;
    if (prefillable) {
      textarea.value = result.text;
    }
    textarea.setAttribute(
      "aria-describedby",
      prefillable ? errorId : errorId + " " + prefillNoteId
    );
    form.appendChild(textarea);

    if (!prefillable && result) {
      // A truncated display is missing the tail of the value, and a redacted
      // one contains mask text: neither may be pre-filled as if it were the
      // operator's own valid JSON.
      var prefillNote = document.createElement("div");
      prefillNote.id = prefillNoteId;
      prefillNote.className = "text-xs text-amber-700 dark:text-amber-300";
      prefillNote.setAttribute("data-panel-fork-prefill-note", "1");
      prefillNote.textContent =
        "The displayed result is truncated or redacted, so it was not pre-filled; provide the full override JSON.";
      form.appendChild(prefillNote);
    }

    var reasonLabel = document.createElement("label");
    reasonLabel.className = "block text-xs font-medium";
    reasonLabel.htmlFor = reasonId;
    reasonLabel.textContent = "Reason for fork";
    form.appendChild(reasonLabel);

    var reasonInput = document.createElement("input");
    reasonInput.id = reasonId;
    reasonInput.type = "text";
    reasonInput.name = "reason";
    reasonInput.className = "w-full text-xs border rounded p-2 dark:bg-slate-800";
    form.appendChild(reasonInput);

    var csrfInput = document.createElement("input");
    csrfInput.type = "hidden";
    csrfInput.name = "csrf_token";
    csrfInput.value = token;
    form.appendChild(csrfInput);

    var button = document.createElement("button");
    button.type = "submit";
    button.className = "px-3 py-1.5 rounded bg-blue-600 text-white text-xs hover:bg-blue-700 disabled:opacity-60";
    button.textContent = "Fork run";
    form.appendChild(button);

    var statusNote = document.createElement("div");
    statusNote.className = "text-xs text-slate-600 dark:text-slate-300";
    statusNote.setAttribute("role", "status");
    statusNote.setAttribute("aria-live", "polite");
    statusNote.setAttribute("data-panel-fork-feedback", "1");
    form.appendChild(statusNote);

    var errorNote = document.createElement("div");
    errorNote.id = errorId;
    errorNote.className = "hidden text-xs text-red-600 dark:text-red-400";
    errorNote.setAttribute("role", "alert");
    errorNote.setAttribute("data-panel-fork-error", "1");
    form.appendChild(errorNote);

    // An edit changes the request, so it rotates the retry identity; a
    // dropped response keeps it, and a completed attempt resolves it.
    function rotateForkKey() {
      idempotencyKey = newForkIdempotencyKey();
    }
    textarea.addEventListener("input", rotateForkKey);
    reasonInput.addEventListener("input", rotateForkKey);

    form.addEventListener("submit", function (ev) {
      ev.preventDefault();
      errorNote.classList.add("hidden");
      errorNote.textContent = "";
      statusNote.textContent = "Forking…";
      button.disabled = true;
      var fd = new FormData();
      fd.set("override", textarea.value);
      fd.set("reason", reasonInput.value);
      fd.set("idempotency_key", idempotencyKey);
      fd.set("csrf_token", csrfInput.value);
      fetch(form.getAttribute("action"), { method: "POST", body: fd })
        .then(function (r) {
          return r.text().then(function (text) {
            var body = null;
            try {
              body = text ? JSON.parse(text) : null;
            } catch {
              body = null;
            }
            return { ok: r.ok, status: r.status, body: body };
          });
        })
        .then(function (res) {
          button.disabled = false;
          var body = res.body || {};
          if (!res.ok || body.status !== "forked") {
            var detail =
              typeof body.detail === "string"
                ? body.detail
                : typeof body.reason === "string"
                  ? body.reason
                  : "HTTP " + res.status;
            statusNote.textContent = "";
            errorNote.classList.remove("hidden");
            errorNote.textContent = "Fork refused: " + detail;
            announcePanelStatus("Fork refused.");
            if (button.focus) button.focus();
            return;
          }
          // Only a response that confirms the fork succeeded resolves the
          // retry identity: a proxy 502/504 or a truncated body may follow
          // a committed backend write, so retrying must reuse the nonce.
          rotateForkKey();
          var targetUrl =
            typeof body.url === "string" && body.url
              ? body.url
              : BASE + "/workflows/" + body.run_id;
          statusNote.textContent = "Forked run " + body.run_id + ": ";
          var link = document.createElement("a");
          link.href = targetUrl;
          link.className =
            "text-blue-600 dark:text-blue-400 hover:underline rounded focus:outline-none focus-visible:ring-2 focus-visible:ring-blue-500";
          link.setAttribute("data-panel-fork-result-link", "1");
          link.textContent = "open forked run";
          statusNote.appendChild(link);
          announcePanelStatus("Forked run created.");
        })
        .catch(function (err) {
          button.disabled = false;
          statusNote.textContent = "";
          errorNote.classList.remove("hidden");
          errorNote.textContent = "The fork failed: " + err.message;
          announcePanelStatus("Fork failed.");
        });
    });

    section.appendChild(form);
    panelBody.appendChild(section);
  }

  function showPanelError(text) {
    panelLoading.classList.add("hidden");
    panelBody.classList.add("hidden");
    announcePanelStatus("");
    panelError.textContent = text;
    panelError.classList.remove("hidden");
  }

  // ── the node I/O section (the wired input + the decoded output —
  // every value lands via textContent: the escaping law's DOM form) ────
  function renderIo(io) {
    var host = panel ? panel.querySelector('[data-panel="io"]') : null;
    if (!host) return;
    host.innerHTML = "";
    var blocks = [];
    io = io || {};
    var input = io.input;
    if (input && Object.keys(input).length) {
      blocks.push(["input — the wired args (display-redacted through the engine's own pipeline)", JSON.stringify(input, null, 2)]);
    } else {
      blocks.push(["input — the wired args", "none recorded on the row (the entry input and the wiring's data args ride the node's payload; a parent-result arg resolves at run time)"]);
    }
    var capture = io.capture;
    if (capture) {
      var captureText = JSON.stringify(capture, null, 2);
      if (capture.__truncated__ !== undefined) {
        captureText += "\n(the engine cut " + capture.__truncated__ + " characters at the write — the __truncated__ marker)";
      }
      // which attempt's capture this is — the read prefers the latest failed attempt,
      // so a later success's NULL capture never hides the failure's.
      var which = io.capture_attempt !== undefined && io.capture_attempt !== null
        ? " — attempt " + io.capture_attempt + " (" + (io.capture_status || "failed") + ")"
        : "";
      blocks.push(["failure capture" + which + " — as the engine wrote it (redacted + truncated at persistence)", captureText]);
    } else if (io.capture_pruned) {
      // the run's step history was deleted by the retention arms — the honest state,
      // never the suppression lie (the capture was not policy-suppressed; it
      // is gone).
      blocks.push(["failure capture", "the flow history was pruned by retention — this run's step ledger (and its failure captures) is gone; the capture was not policy-suppressed"]);
    } else if (io.capture_suppressed) {
      blocks.push(["failure capture", "captured nothing — the workflow's capture policy suppressed it (this panel never substitutes raw rows for a suppressed capture)"]);
    }
    var result = io.result;
    if (result && result.text) {
      blocks.push(["output — the decoded result (display-redacted)" + (result.truncated ? " — TRUNCATED for display; the full value stays in the row" : ""), result.text]);
      // the server pre-trims a huge result before its redaction walk and names the
      // cut — the arm rides beside the text, never a silent discard.
      if (result.walk_note) {
        blocks.push(["output — walk budget", result.walk_note]);
      }
    } else if (!capture && !io.capture_suppressed) {
      blocks.push(["output — the decoded result", "no result captured yet"]);
    }
    blocks.forEach(function (pair) {
      var h = document.createElement("div");
      h.className = "font-semibold mt-2";
      h.textContent = pair[0];
      host.appendChild(h);
      var pre = document.createElement("pre");
      pre.className = "text-xs bg-slate-50 dark:bg-slate-800 p-2 rounded overflow-x-auto";
      pre.textContent = pair[1];
      host.appendChild(pre);
    });
    host.classList.remove("hidden");
  }

  if (panel) {
    // one delegated listener (the ticket's shape) — click + keyboard
    // (Enter/Space on a focused node) both land here.
    graphHost.addEventListener("click", function (ev) {
      var g = ev.target.closest("[data-node-key]");
      if (g) openPanel(g.getAttribute("data-node-key"));
    });
    graphHost.addEventListener("keydown", function (ev) {
      if (ev.key !== "Enter" && ev.key !== " ") return;
      var g = ev.target.closest("[data-node-key]");
      if (g) {
        ev.preventDefault();
        openPanel(g.getAttribute("data-node-key"));
      }
    });
    panel.querySelector('[data-panel="close"]').addEventListener("click", function () {
      panel.classList.add("hidden");
      announcePanelStatus("");
      if (lastPanelTrigger && document.contains(lastPanelTrigger) && lastPanelTrigger.focus) {
        lastPanelTrigger.focus();
      }
    });
    // Nodes table rows open the same panel: the node key is a real button
    // (semantic focus/activation), the row itself is a pointer convenience,
    // and interactive controls inside the row keep their own behaviour.
    var nodeTable = document.querySelector('[data-wf="node-table"]');
    if (nodeTable) {
      nodeTable.addEventListener("click", function (ev) {
        var target = ev.target;
        if (!target || !target.closest) return;
        var opener = target.closest("[data-wf-node-open]");
        if (opener) {
          openPanel(opener.getAttribute("data-wf-node-open"));
          return;
        }
        if (target.closest("a, button, input, select, textarea, label, form")) return;
        var row = target.closest("[data-wf-node-row]");
        if (row) openPanel(row.getAttribute("data-wf-node-row"));
      });
      nodeTable.addEventListener("keydown", function (ev) {
        if (ev.key !== "Enter" && ev.key !== " ") return;
        var target = ev.target;
        if (!target || !target.closest) return;
        var opener = target.closest("[data-wf-node-open]");
        if (opener) {
          ev.preventDefault();
          openPanel(opener.getAttribute("data-wf-node-open"));
          return;
        }
        var row = target.closest("[data-wf-node-row]");
        if (row && target === row) {
          ev.preventDefault();
          openPanel(row.getAttribute("data-wf-node-row"));
        }
      });
    }
  }

  // ── the Resolve form (the typed door's guarded POST: form-encoded —
  // the CSRF token is a form field, the admin's own convention) ─────────
  document.querySelectorAll('[data-wf-form="resolve"]').forEach(function (form) {
    form.addEventListener("submit", function (ev) {
      ev.preventDefault();
      var decisionEl = form.querySelector('[name="decision"]');
      var holdId = form.getAttribute("data-hold-id");
      var fd = new FormData();
      fd.set("hold_id", holdId);
      fd.set("decision", decisionEl.value);
      fd.set("reason", "resolved from the admin workflow page");
      fd.set("csrf_token", form.querySelector('[name="csrf_token"]').value);
      fetch(BASE + "/api/runs/" + (boot.state ? boot.state.run_id : boot.runId) + "/resolve", {
        method: "POST",
        body: fd
      })
        .then(function (r) { return r.json().then(function (b) { return { ok: r.ok, body: b }; }); })
        .then(function (res) {
          var note = document.createElement("div");
          var ok = res.ok && (res.body.status === "delivered" || res.body.status === "no-op");
          note.className = ok
            ? "text-xs text-green-700 dark:text-green-400 mt-1"
            : "text-xs text-red-600 dark:text-red-400 mt-1";
          note.textContent = !ok
            ? "refused: " + (res.body.detail || res.body.reason || "unknown")
            : res.body.status === "no-op"
              ? (res.body.reason || "already resolved")
              : "delivered — the node resumes on its next drive";
          form.appendChild(note);
        })
        .catch(function (err) {
          var note = document.createElement("div");
          note.className = "text-xs text-red-600 dark:text-red-400 mt-1";
          note.textContent = "the resolve failed: " + err.message;
          form.appendChild(note);
        });
    });
  });

  // ── the confirm dialogs (the rerun forms' native-POST guard): a form
  // that declares data-confirm asks once before the browser submits —
  // the submit stays native (no fetch), so the 303 redirect + the
  // refusal banner land the defined state with or without this script. ──
  document.querySelectorAll("form[data-confirm]").forEach(function (form) {
    form.addEventListener("submit", function (ev) {
      if (!window.confirm(form.getAttribute("data-confirm"))) ev.preventDefault();
    });
  });

  // ── the Abandon form (the operator door: the resolve handler's guarded
  // POST, minus the decision — an abandon is a stop-wait, not a verdict).
  // Registered after the confirm block: the confirm handler's cancel
  // lands as defaultPrevented, and this handler's fetch skips it — the
  // dialog asks once and a "no" never abandons. The success note names
  // the fail-close (the body sees Expired), not a resume. ─────────────
  document.querySelectorAll('[data-wf-form="abandon"]').forEach(function (form) {
    form.addEventListener("submit", function (ev) {
      if (ev.defaultPrevented) return; // the confirm dialog said no
      ev.preventDefault();
      var holdId = form.getAttribute("data-hold-id");
      var fd = new FormData();
      fd.set("hold_id", holdId);
      fd.set("reason", "abandoned from the admin workflow page");
      fd.set("csrf_token", form.querySelector('[name="csrf_token"]').value);
      fetch(BASE + "/api/runs/" + (boot.state ? boot.state.run_id : boot.runId) + "/abandon", {
        method: "POST",
        body: fd
      })
        .then(function (r) { return r.json().then(function (b) { return { ok: r.ok, body: b }; }); })
        .then(function (res) {
          var note = document.createElement("div");
          var ok = res.ok && (res.body.status === "delivered" || res.body.status === "no-op");
          note.className = ok
            ? "text-xs text-green-700 dark:text-green-400 mt-1"
            : "text-xs text-red-600 dark:text-red-400 mt-1";
          note.textContent = !ok
            ? "refused: " + (res.body.detail || res.body.reason || "unknown")
            : res.body.status === "no-op"
              ? (res.body.reason || "already resolved")
              : "abandoned — the wait fails closed";
          form.appendChild(note);
        })
        .catch(function (err) {
          var note = document.createElement("div");
          note.className = "text-xs text-red-600 dark:text-red-400 mt-1";
          note.textContent = "the abandon failed: " + err.message;
          form.appendChild(note);
        });
    });
  });

  // ── boot: render the mermaid once, then connect ──────────────────────
  if (window.mermaid) {
    window.mermaid.initialize({ startOnLoad: false, securityLevel: "strict" });
    window.mermaid.render("wf-graph-render", boot.mermaid).then(function (res) {
      graphHost.innerHTML = res.svg;
      var svg = graphHost.querySelector("svg");
      if (svg) bindSvg(svg);
      connect();
    }).catch(function (err) {
      // the error state for the graph surface: the render failed — say why (the rows
      // are still readable below), never a blank box.
      graphHost.innerHTML = "";
      var div = document.createElement("p");
      div.className = "text-sm text-red-600 dark:text-red-400 p-4";
      div.textContent = "The graph render failed: " + err.message +
        " — the node table below carries the same state.";
      graphHost.appendChild(div);
      connect();
    });
  } else {
    // mermaid did not load (an air-gapped asset loss) — the node list is the same
    // state's second renderer.
    setStreamState("static", "graph renderer unavailable — the node list below is the state");
    connect();
  }
})();
