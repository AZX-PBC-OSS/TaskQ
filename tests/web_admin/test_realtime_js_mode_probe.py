"""Behavioural tests for the job-detail progress driver in ``static/realtime.js``.

Driven under Node with the browser surface stubbed (``document``, ``fetch``,
``EventSource``, timers), the same shape as the admin.js harness: assertions
are on which requests the module issues and how the mode badge reacts, not on
source text. Node is the only JS runtime the repository has; the tests skip
where it is absent.
"""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

pytestmark = [pytest.mark.fastapi]

pytest.importorskip("fastapi")

REALTIME_JS = (
    Path(__file__).resolve().parents[2] / "src" / "taskq" / "web" / "static" / "realtime.js"
)

requires_node = pytest.mark.skipif(
    shutil.which("node") is None, reason="realtime.js behaviour is driven under Node"
)

# A minimal browser: the badge, the progress section, and the page's config
# island are the elements the module touches; fetch answers /sse/mode with the
# scripted verdict and every other URL (the poll) with an empty body; timers
# are virtual.
_HARNESS = r"""
const fs = require("fs");
const src = fs.readFileSync(process.argv[process.argv.length - 2], "utf8");
const scenario = process.argv[process.argv.length - 1];

const log = [];
let now = 0;
let timers = [];
let nextTimer = 1;
let wantRealtime = scenario === "redis-returns";

// The page's config: job_detail.html renders it as an inert JSON island,
// so the harness serves it through getElementById like the real page. The
// two withheld shapes are what a broken page can serve instead: no island
// at all, and an island whose keys drifted from the driver's contract.
const pollIntervalMs = scenario === "configured-cadence" ? 2500 : 1000;
let config = {
    textContent: JSON.stringify({ basePath: "/taskq", pollIntervalMs }),
};
if (scenario === "missing-config") config = null;
if (scenario === "drifted-config") {
    config = { textContent: JSON.stringify({ basePath: "/taskq" }) };
}

const badge = {
    attrs: {
        "data-mode": scenario === "redis-returns"
            ? "polling-degraded"
            : scenario === "configured-cadence" ? "polling" : "realtime",
    },
    textContent: "",
    setAttribute(k, v) { this.attrs[k] = v; },
    getAttribute(k) { return this.attrs[k]; },
};
const section = { attrs: { "data-job-id": "j1" }, getAttribute(k) { return this.attrs[k]; } };

global.document = {
    addEventListener(name, fn) { if (name === "DOMContentLoaded") fn(); },
    getElementById(id) {
        if (id === "progress-section") return section;
        if (id === "taskq-job-detail-config") return config;
        return null;
    },
    querySelector(sel) { return sel === ".taskq-badge" ? badge : null; },
    createElement() { return {}; },
};

global.EventSource = class {
    constructor(url) { this.url = url; this.handlers = {}; log.push("sse-open:" + url); }
    addEventListener(name, fn) { this.handlers[name] = fn; }
    close() { log.push("sse-close"); }
};

global.setInterval = (fn, ms) => { const id = nextTimer++; timers.push({ id, fn, ms, due: now + ms }); return id; };
global.clearInterval = (id) => { timers = timers.filter((t) => t.id !== id); };

global.fetch = async (url) => {
    log.push("fetch:" + url.split("?")[0]);
    const body = url.endsWith("/sse/mode") ? { realtime: wantRealtime } : {};
    // Real promise contract (the module awaits res.json()); the poll
    // body has no progress data and the ETag getter answers null, so the
    // cursor never advances on this stub's empty state.
    return { status: 200, json: () => Promise.resolve(body), headers: { get: () => null } };
};

async function advance(ms) {
    const target = now + ms;
    while (true) {
        const due = timers.filter((t) => t.due <= target).sort((a, b) => a.due - b.due)[0];
        if (!due) break;
        now = due.due; due.due += due.ms; due.fn();
        await new Promise((resolve) => setImmediate(resolve));
    }
    now = target;
    await new Promise((resolve) => setImmediate(resolve));
}

async function main() {
    new Function(src)();
    await advance(30000);
    log.push("mode:" + badge.attrs["data-mode"]);
    process.stdout.write(JSON.stringify(log));
}

main();
"""


def _run(scenario: str) -> subprocess.CompletedProcess[str]:
    node = shutil.which("node")
    assert node is not None
    # No per-spawn wall-clock deadline on purpose: the harness is fully
    # virtual (scripted fetches, virtual timers, a synchronous log), so
    # the child's exit is the only event worth waiting for, and a fixed
    # deadline is a delay that races child startup, not a behaviour gate.
    # Under co-tenant load (-n 4 plus a CPU/IO stressor) a starved Node
    # startup blew a 30s deadline and turned a behaviourally-correct pin
    # red (the same child runs in ~60ms of CPU once scheduled). A wedged
    # child is the suite-wide pytest-timeout budget's job (--timeout=300
    # in addopts, every lane): it fails the hung test by name with a
    # stack dump instead of guessing a threshold no load condition can
    # justify.
    return subprocess.run(  # noqa: S603  # Why: fixed argv, no shell; the harness and scenario names are this file's own constants.
        [node, "-e", _HARNESS, "--", str(REALTIME_JS), scenario],
        capture_output=True,
        text=True,
    )


def _drive(scenario: str) -> list[str]:
    result = _run(scenario)
    if result.returncode != 0:
        # Surface the child's stderr: a harness crash (a stub drift, a
        # scenario typo) must name the JS error, not exit status 1.
        pytest.fail(
            f"the harness Node process exited {result.returncode} "
            f"(its stderr follows)\n{result.stderr}"
        )
    return json.loads(result.stdout)


@requires_node
def test_mode_probe_polls_the_sse_mode_endpoint_not_the_worker_health_route() -> None:
    """The 30 s probe asks the admin router's own /sse/mode - never the
    worker health router's /jobs/health/ready, which a mounted
    admin UI never serves (the probe would 404 forever and a degraded page
    would never recover)."""
    log = _drive("realtime-stays")
    assert "fetch:/taskq/sse/mode" in log
    assert not any("health/ready" in entry for entry in log)


@requires_node
def test_redis_returning_upgrades_a_degraded_page_to_realtime() -> None:
    """A page that rendered polling-degraded upgrades itself when the probe
    reports Redis back: badge flips to real-time mode and the SSE stream for
    the job opens without a manual reload."""
    log = _drive("redis-returns")
    assert "fetch:/taskq/sse/mode" in log
    assert "sse-open:/taskq/jobs/api/job/j1/progress/stream" in log
    assert log[-1] == "mode:realtime"


@requires_node
def test_redis_failing_degrades_a_realtime_page_to_polling() -> None:
    """The inverse transition still works: the stream closes and the poll
    takes over when the probe reports Redis gone."""
    log = _drive("realtime-stays")
    assert "sse-close" in log
    assert log[-1] == "mode:polling-degraded"


@requires_node
@pytest.mark.parametrize(
    ("scenario", "reason"),
    [
        ("missing-config", "the #taskq-job-detail-config JSON island is missing"),
        (
            "drifted-config",
            "must carry {basePath: string, pollIntervalMs: number}",
        ),
    ],
)
def test_the_driver_refuses_to_boot_without_a_usable_config_island(
    scenario: str, reason: str
) -> None:
    """The config island is the driver's only source for its URL prefix and
    poll cadence, so a page that renders it missing (or with drifted keys)
    must stop the driver at load, naming what it needed. A quiet fallback
    is the failure this pins against: an absent prefix 404s every request,
    and an absent cadence arms ``setInterval`` with ``undefined``, which
    fires as fast as the browser allows. Nothing is requested in either
    case."""
    result = _run(scenario)
    assert result.returncode != 0, (
        f"the driver booted without usable config and issued: {result.stdout!r}"
    )
    assert reason in result.stderr, (
        f"the boot failure must name what the page failed to supply, got: {result.stderr!r}"
    )
    assert result.stdout.strip() == "", (
        f"a driver that could not read its config must issue no requests, got: {result.stdout!r}"
    )


@requires_node
def test_polling_uses_the_islands_configured_cadence_and_base_path() -> None:
    """A non-default island cadence must reach the polling timer itself.

    Driving 30 virtual seconds at 2.5 seconds per poll proves both the delay
    and the mounted state URL; a hardcoded one-second timer would issue 30
    requests instead of 12.
    """
    log = _drive("configured-cadence")

    state_polls = [entry for entry in log if entry == "fetch:/taskq/jobs/api/job/j1/state"]
    assert len(state_polls) == 12, log
    assert not any(entry == "fetch:/jobs/api/job/j1/state" for entry in log), (
        "the state poll must retain the island's mounted base path"
    )
