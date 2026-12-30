"""The admin UI under V8's literal dynamic-code-generation ban.

A host that serves the admin pages with ``Content-Security-Policy:
script-src 'self'`` (zero ``'unsafe-inline'``, zero ``'unsafe-eval'``) blocks
two things the UI used to rely on: inline executable script, and any string
compiled into code at runtime - the standard Alpine build's evaluator, a
``new Function`` template helper, an ``eval`` in a page script.

This module runs the five CSP-critical scripts the admin ships
(``alpine.min.js``, ``chrome.js``, ``admin.js``, ``realtime.js``,
``workflows.js``) under ``node --disallow-code-generation-from-strings``: V8
itself refuses to compile a string, so a regression throws ``EvalError`` at
the exact call site instead of surfacing as a silently inert page in a
browser. Each scenario drives the flows a page performs - the pre-paint theme
and the confirm prompts, the jobs page's components evaluated through the real
CSP evaluator against the expressions the served page carries, the progress
driver's poll, and the run page's boot graph - and configures them from the
JSON islands the server actually rendered, so producer and consumer are
exercised together.

Most scenarios use small DOM doubles. The htmx poll scenarios use the existing
jsdom dependency to exercise htmx's real swap, focus and failure behaviour: the
swap scenario boots htmx itself through the window's `eval`, so it runs without
the no-codegen flag, while the failed-poll scenarios (server and transport
failures, then recovery, on the fleet, insights and queues pages) keep the ban.
Node is the repository's only JS runtime; the module skips on a developer
machine without it and fails in CI, where the workflow installs it.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from functools import cache
from pathlib import Path
from typing import Any

import asyncpg
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from fastapi import FastAPI
from fastapi.testclient import TestClient

from . import (  # Why: importorskip guard must precede.
    RENDER_ONLY_SCRIPTS,
    RedisProbe,
    ServedPage,
    StubPool,
)
from ._fixtures import (  # pyright: ignore[reportPrivateUsage]  # Why: the strict-CSP render tier's own script set; building on it keeps one home for those answers.
    _CSP_SCRIPTS,
    STRICT_CSP_ROUTE_URLS,
)
from .test_fleet_render import (  # pyright: ignore[reportPrivateUsage]  # Why: the populated Fleet fixture owns the scroll regions under test.
    _census_row,
    _FailingReadPool,
    _fleet_pool,
    _Mounted,
    _seeded_console_pool,
    _wait_row,
)

pytestmark = [pytest.mark.fastapi]

_HARNESS = Path(__file__).with_name("strict_csp_runtime.js")
_STATIC_DIR = Path(__file__).resolve().parents[2] / "src" / "taskq" / "web" / "static"


def _served_url(strict_csp_admin_app: FastAPI, url: str) -> ServedPage:
    """Any rendered admin URL, parsed for its script inputs."""
    response = TestClient(strict_csp_admin_app).get(url)
    assert response.status_code == 200, f"{url} answered {response.status_code}"
    page = ServedPage()
    page.feed(response.text)
    page.close()
    return page


def _served_page(strict_csp_admin_app: FastAPI, route: str) -> ServedPage:
    """The rendered page for one audited route, parsed for its script inputs."""
    return _served_url(strict_csp_admin_app, STRICT_CSP_ROUTE_URLS[route])


def _directive_payload(page: ServedPage) -> list[dict[str, str]]:
    """The page's directives as the harness consumes them (JSON key/value pairs)."""
    return [{"name": name, "value": value or ""} for name, value in page.directives]


@cache
def _report(scenario: str, payload_json: str, *, disallow_codegen: bool = True) -> dict[str, Any]:
    """One harness run's report, per distinct scenario and payload.

    The run costs a subprocess, and every scenario's payload is derived from a
    deterministic server render, so the observable result is memoised: the
    focused tests below share one run apiece instead of paying a subprocess per
    assertion.
    """
    node = shutil.which("node")
    if node is None:
        if os.environ.get("CI"):
            pytest.fail(
                "node is not on PATH in CI: the strict-CSP runtime proof would skip "
                "silently; the workflow's setup-node step is missing or broken"
            )
        pytest.skip("the admin scripts are driven under Node")
    payload = {**json.loads(payload_json), "staticDir": str(_STATIC_DIR)}
    command = [node]
    if disallow_codegen:
        command.append("--disallow-code-generation-from-strings")
    command.extend([str(_HARNESS), scenario])
    result = subprocess.run(  # noqa: S603  # Why: fixed argv, no shell; the harness path and stdin payload are this module's own.
        command,
        input=json.dumps(payload),
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, (
        f"the {scenario} harness exited {result.returncode} "
        f"(disallow_codegen={disallow_codegen})\n{result.stderr}"
    )
    report: dict[str, Any] = json.loads(result.stdout)
    # A stage that threw is reported, never swallowed: name the stage and the
    # underlying error (an EvalError here IS the finding) before any assertion
    # on the scenario's outcome.
    assert report["errors"] == [], json.dumps(report["errors"], indent=2)
    return report


def _chrome() -> dict[str, Any]:
    return _report("chrome", "{}")["result"]


def _jobs(
    strict_csp_admin_app: FastAPI, *, url: str = "/jobs"
) -> tuple[ServedPage, dict[str, Any]]:
    """The served jobs page and its scenario report (one harness run shared)."""
    page = _served_url(strict_csp_admin_app, url)
    payload = {
        "statusClasses": page.island("taskq-status-classes"),
        "jobConfig": page.island("taskq-job-config"),
        "directives": _directive_payload(page),
    }
    return page, _report("alpine", json.dumps(payload))["result"]


def _history(
    strict_csp_admin_app: FastAPI, *, url: str = "/history"
) -> tuple[ServedPage, dict[str, Any]]:
    """The served history page and its scenario report (one harness run shared)."""
    page = _served_url(strict_csp_admin_app, url)
    payload = {
        "statusClasses": page.island("taskq-status-classes"),
        "statusConfig": page.island("taskq-status-combobox-config"),
        "directives": _directive_payload(page),
    }
    return page, _report("alpine", json.dumps(payload))["result"]


# ── chrome.js ────────────────────────────────────────────────────────────


def test_chrome_js_loads_and_runs_under_the_no_codegen_ban() -> None:
    """Smoke proof that ``chrome.js`` runs theme toggle, icon boot, and confirm
    delegation under V8's literal codegen ban (the full behavioural matrix lives
    in ``test_chrome_js.py``, which runs under the same flag)."""
    assert _chrome() == {
        "darkBefore": True,
        "pressedBefore": "true",
        "darkAfter": False,
        "pressedAfter": "false",
        "stored": "light",
        "icons": 2,
        "confirmPrompt": "Deregister billing?",
        "confirmPrevented": True,
    }


# ── alpine.min.js + admin.js ─────────────────────────────────────────────


def test_the_vendored_csp_alpine_boots_and_registers_the_jobs_components(
    strict_csp_admin_app: FastAPI,
) -> None:
    """``alpine:init`` reaches ``admin.js``, both components register against
    the real library, and the library is the CSP build."""
    _, jobs = _jobs(strict_csp_admin_app)
    assert jobs["version"] == "3.14.9"
    assert sorted(jobs["components"]) == ["jobsPage", "statusCombobox"]


def test_every_served_jobs_directive_resolves_under_the_csp_evaluator(
    strict_csp_admin_app: FastAPI,
) -> None:
    """The template may only bind expressions the CSP evaluator can resolve: a
    ternary, a call with arguments, or a member no component exposes is logged
    and skipped by Alpine in a browser; here it fails the run."""
    page, jobs = _jobs(strict_csp_admin_app)
    directive_names = {name for name, _ in page.directives}
    assert {"x-data", "x-for", "@click", "x-text"} <= directive_names, sorted(directive_names)
    assert len(page.directives) >= 30, f"only {len(page.directives)} directives found"

    evaluated = jobs["directives"]
    assert evaluated["unresolved"] == []
    assert evaluated["handlersNotFunctions"] == []
    valued = [(name, value) for name, value in page.directives if value]
    assert evaluated["evaluated"] == len(valued), (
        f"{evaluated['evaluated']} of {len(valued)} expression-bearing directives were evaluated"
    )


def test_the_history_page_registers_only_the_combobox_it_renders(
    strict_csp_admin_app: FastAPI,
) -> None:
    """``/history`` renders the shared status combobox and no job table, so the
    load must register ``statusCombobox`` alone: a registered ``jobsPage``
    there would poll a table the page does not have and open an SSE stream for
    it."""
    _, history = _history(strict_csp_admin_app)
    assert history["version"] == "3.14.9"
    assert history["components"] == ["statusCombobox"]
    assert history["page"] is None


def test_every_served_history_directive_resolves_under_the_csp_evaluator(
    strict_csp_admin_app: FastAPI,
) -> None:
    """The shared combobox macro's directives resolve through the same CSP
    evaluator on the page that renders it without a job config."""
    page, history = _history(strict_csp_admin_app)
    directive_names = {name for name, _ in page.directives}
    assert {"x-data", "x-for", "@click", "x-text", "@keydown.escape"} <= directive_names, sorted(
        directive_names
    )

    evaluated = history["directives"]
    assert evaluated["unresolved"] == []
    assert evaluated["handlersNotFunctions"] == []
    valued = [(name, value) for name, value in page.directives if value]
    assert evaluated["evaluated"] == len(valued), (
        f"{evaluated['evaluated']} of {len(valued)} expression-bearing directives were evaluated"
    )


def test_the_history_combobox_starts_from_the_selection_its_island_names(
    strict_csp_admin_app: FastAPI,
) -> None:
    """The history combobox's options and starting selection come from the
    page's own config island - the server's render is the only source."""
    page, history = _history(strict_csp_admin_app)
    config = json.loads(page.island("taskq-status-combobox-config"))
    selection = history["selection"]

    assert config["allStatuses"] == sorted(
        [
            "abandoned",
            "cancelled",
            "crashed",
            "failed",
            "pending",
            "running",
            "scheduled",
            "succeeded",
        ]
    )
    # The unfiltered page selects the five terminal statuses: three render as
    # chips, the badge counts the rest.
    assert config["selectedStatuses"] == [
        "abandoned",
        "cancelled",
        "crashed",
        "failed",
        "succeeded",
    ]
    assert selection["allStatuses"] == config["allStatuses"]
    assert selection["displayBefore"] == "5 selected"
    assert selection["visibleChipCountBefore"] == 3
    assert selection["overflowBadgeTextBefore"] == "+2 more"
    # The operator's selection drives the presets exactly as on /jobs.
    assert selection["activeCount"] == 3
    assert selection["terminalCount"] == 5
    assert selection["terminalText"] == "5 selected"
    assert selection["noneText"] == "All statuses"


def test_the_history_combobox_selection_follows_the_operators_query(
    strict_csp_admin_app: FastAPI,
) -> None:
    """A deep-linked status filter reaches the component as the island's
    selected list, so the page opens showing the operator's rows and chips."""
    page, history = _history(strict_csp_admin_app, url="/history?status=failed&status=running")
    config = json.loads(page.island("taskq-status-combobox-config"))
    selection = history["selection"]

    assert config["selectedStatuses"] == ["failed", "running"]
    assert selection["displayBefore"] == "failed, running"
    assert selection["visibleChipCountBefore"] == 2
    assert selection["showOverflowBadgeBefore"] is False


def test_history_clear_round_trips_as_all_statuses(
    strict_csp_admin_app: FastAPI,
) -> None:
    """Clear means no status restriction on history too: submitting that
    selection must not omit ``status`` and thereby restore the route's
    terminal-only default."""
    _, history = _history(strict_csp_admin_app)
    submitted = history["selection"]["submittedAfterNone"]

    response = TestClient(strict_csp_admin_app).get(
        "/history", params=[("status", status) for status in submitted]
    )
    assert response.status_code == 200, response.text[:400]
    page = ServedPage()
    page.feed(response.text)
    page.close()
    config = json.loads(page.island("taskq-status-combobox-config"))
    assert config["selectedStatuses"] == history["selection"]["allStatuses"]


def test_escape_closes_the_combobox_and_restores_focus_to_its_trigger(
    strict_csp_admin_app: FastAPI,
) -> None:
    """The popup's checkboxes leave the DOM with the popup, so Escape must hand
    focus back to the trigger rather than let it fall to document.body - and a
    closed combobox must leave the key to the page."""
    _, jobs = _jobs(strict_csp_admin_app)
    _, history = _history(strict_csp_admin_app)
    for report in (jobs, history):
        escape = report["escape"]
        assert escape["openAfter"] is False
        assert escape["focusAfterOpen"] == ["trigger"]
        assert escape["focusAfterClosed"] == [], (
            "a closed combobox must not steal Escape from the page"
        )


def test_admin_js_refuses_a_page_that_rendered_neither_config_island(
    strict_csp_admin_app: FastAPI,
) -> None:
    """Neither admin.js page may fall back to defaults: a load on a page that
    rendered no config island names both islands it looked for."""
    status_classes = _served_url(strict_csp_admin_app, "/jobs").island("taskq-status-classes")
    thrown = _report("no-config", json.dumps({"statusClasses": status_classes}))["result"]["thrown"]
    assert thrown is not None, "admin.js loaded on a page with no config island"
    assert "taskq-status-combobox-config" in thrown
    assert "taskq-job-config" in thrown


def test_the_jobs_tab_and_live_controls_work_under_the_no_codegen_ban(
    strict_csp_admin_app: FastAPI,
) -> None:
    """The tab switch, the live toggle, and the transports they own run through
    their real methods, with the page's own configuration island as input."""
    page, jobs = _jobs(strict_csp_admin_app)
    config = json.loads(page.island("taskq-job-config"))
    controls = jobs["page"]

    assert controls["tabBefore"] == config["tab"]
    assert controls["isLiveTabBefore"] is True
    assert "border-blue-500" in controls["liveTabClassWhileLive"]
    assert controls["rangeText"] == "0"  # the empty filtered set, from the island's totals
    assert controls["tabAfterArchive"] == "archived"
    assert controls["isLiveTabAfterArchive"] is False
    assert "border-blue-500" in controls["archivedTabClass"]
    assert controls["tabAfterLive"] == "live"
    assert controls["liveLabelWhileLive"] == "\u25cf Live"
    assert "bg-blue-600" in controls["liveToggleClassWhileLive"]
    assert controls["eventSources"] == [f"{config['basePath']}/sse/jobs"]
    assert config["pollIntervalMs"] in controls["intervalDelays"]
    assert controls["pausedLabel"] == "\u25cb Paused"
    assert controls["isPaused"] is True
    assert controls["liveInputWhilePaused"] == "off"


def test_the_jobs_capped_total_resolves_to_the_servers_lower_bound(
    strict_csp_admin_app: FastAPI,
) -> None:
    """A capped island makes the header's range a lower bound, not a figure.

    The page binds the range as a CSP dot path, so the capped spelling has to
    resolve through the real evaluator rather than an expression: this run boots
    the component from an island whose total stopped at the server's cap. The
    polite announcement's boot text and the swap and poll transitions are the
    behavioural half, driven in ``test_admin_js_live_refresh.py``.
    """
    page = _served_url(strict_csp_admin_app, "/jobs")
    config = json.loads(page.island("taskq-job-config"))
    config["totalRows"] = 1
    config["totalCount"] = 1000
    config["totalCountCapped"] = True
    payload = {
        "statusClasses": page.island("taskq-status-classes"),
        "jobConfig": json.dumps(config),
        "directives": _directive_payload(page),
    }

    result = _report("alpine", json.dumps(payload))["result"]

    assert result["directives"]["unresolved"] == []
    assert result["page"]["rangeText"] == "1\u20131 of 1,000+"


def test_a_timed_out_jobs_poll_surfaces_the_alert_and_recovers_under_the_ban(
    strict_csp_admin_app: FastAPI,
) -> None:
    """The jobs page's own poll (admin.js's fetch loop) under the codegen ban.

    Booted from the served page's config islands, an HTMX navigation failure
    raises the shared stale-data alert and the live poll's first tick meets the
    503 timeout page, raising the component's own alert without swapping. The
    next tick meets the server's swapped table fragment: both alerts clear, the
    container is replaced, and the header re-reads that fragment's data-total.
    """
    page = _served_url(strict_csp_admin_app, "/jobs")
    config = json.loads(page.island("taskq-job-config"))
    config["totalRows"] = 1
    config["totalCount"] = 1000
    config["totalCountCapped"] = True

    swapped = TestClient(strict_csp_admin_app).get("/jobs", headers={"HX-Request": "true"})
    assert swapped.status_code == 200, swapped.text[:300]
    container_match = re.search(
        '<div id="job-table-container"[^>]*data-total="(\\d+)"'
        '[^>]*data-total-capped="(true|false)"',
        swapped.text,
    )
    assert container_match is not None, "the swapped fragment must carry the total attributes"

    result = _report(
        "jobs-poll-failure",
        json.dumps(
            {
                "statusClasses": page.island("taskq-status-classes"),
                "jobConfig": json.dumps(config),
                "directives": _directive_payload(page),
                "refreshed": swapped.text,
                "fragmentAttrs": {
                    "data-total": container_match.group(1),
                    "data-total-capped": container_match.group(2),
                },
            }
        ),
    )["result"]

    assert result["rangeBefore"] == "1\u20131 of 1,000+"
    assert result["fetchedStatuses"] == [503, 200]

    after_failure = result["afterFailure"]
    assert after_failure["hasPollError"] is True
    assert after_failure["sharedNoticePresent"] is True
    assert "503" in after_failure["pollError"]
    assert "timed out" in after_failure["pollError"]
    assert after_failure["rangeText"] == result["rangeBefore"], (
        "a timed-out tick swaps nothing: the stale rows and range stay on screen"
    )
    assert after_failure["containerSwapped"] is False

    after_recovery = result["afterRecovery"]
    assert after_recovery["hasPollError"] is False, "a good tick clears the alert"
    assert after_recovery["sharedNoticePresent"] is False, (
        "a good fetch poll clears the shared HTMX stale-data alert too"
    )
    assert after_recovery["containerSwapped"] is True
    fragment_total = int(container_match.group(1))
    assert after_recovery["totalCount"] == fragment_total, (
        "the recovered header re-reads the swapped fragment's own total"
    )
    assert after_recovery["totalCountCapped"] is (container_match.group(2) == "true")
    expected_range = f"1\u20131 of {fragment_total:,}" if fragment_total else "0"
    assert after_recovery["rangeText"] == expected_range


def test_the_status_combobox_selection_works_under_the_no_codegen_ban(
    strict_csp_admin_app: FastAPI,
) -> None:
    """Selection, chip removal, and the four presets run through the
    component's real handlers with the served island's starting selection."""
    page, jobs = _jobs(strict_csp_admin_app)
    config = json.loads(page.island("taskq-job-config"))
    selection = jobs["selection"]

    assert selection["allStatuses"] == config["allStatuses"]
    assert selection["displayBefore"] == "All statuses"
    # Default /jobs selects all 8 statuses: the first 3 render as removable
    # chips and the sibling badge counts the remaining 5.
    assert selection["showSelectedChipsBefore"] is True
    assert selection["visibleChipCountBefore"] == 3
    assert selection["showOverflowBadgeBefore"] is True
    assert selection["overflowBadgeTextBefore"] == "+5 more"
    assert selection["selectedAfterAdd"] == ["succeeded", "failed"]
    assert selection["displayAfterAdd"] == "succeeded, failed"
    # The checkbox list renders in server allStatuses order, not the order the
    # operator clicked.
    assert selection["optionsSelected"] == ["failed", "succeeded"]
    assert selection["chipLabels"] == ["Remove succeeded", "Remove failed"]
    assert selection["selectedAfterRemove"] == ["succeeded"]
    assert selection["displayAfterRemove"] == "succeeded"
    assert selection["allCount"] == len(config["allStatuses"])
    assert selection["allSelected"] == config["allStatuses"]
    assert selection["allText"] == "All statuses"
    assert selection["activeCount"] == 3
    assert selection["activeText"] == "3 selected"
    assert selection["terminalCount"] == 5
    assert selection["terminalText"] == "5 selected"
    assert selection["noneText"] == "All statuses"
    assert selection["showSelectedChipsAfterNone"] is False


def test_archived_jobs_combobox_uses_only_the_servers_terminal_statuses(
    strict_csp_admin_app: FastAPI,
) -> None:
    """The Archived tab's JSON island supplies only the 5 terminal statuses:
    ``statusCombobox`` must render only those 5 options and scope its All and
    Active presets to them rather than offering impossible live statuses."""
    page, jobs = _jobs(strict_csp_admin_app, url="/jobs?tab=archived")
    config = json.loads(page.island("taskq-job-config"))
    selection = jobs["selection"]
    terminal = ["abandoned", "cancelled", "crashed", "failed", "succeeded"]

    assert jobs["directives"]["unresolved"] == []
    assert jobs["directives"]["handlersNotFunctions"] == []
    assert config["allStatuses"] == terminal
    assert selection["allStatuses"] == terminal
    assert selection["visibleChipCountBefore"] == 3
    assert selection["showOverflowBadgeBefore"] is True
    assert selection["overflowBadgeTextBefore"] == "+2 more"
    assert selection["allSelected"] == terminal
    assert selection["allCount"] == 5
    assert selection["activeCount"] == 0


# ── realtime.js ──────────────────────────────────────────────────────────


def _realtime(strict_csp_admin_app: FastAPI) -> tuple[dict[str, Any], dict[str, Any]]:
    """The served job-detail island's parsed config and the scenario report."""
    route = "/jobs/{job_id}"
    page = _served_page(strict_csp_admin_app, route)
    island = page.island("taskq-job-detail-config")
    config = json.loads(island)
    job_id = STRICT_CSP_ROUTE_URLS[route].rsplit("/", 1)[-1]
    payload = {
        "configIsland": island,
        "basePath": config["basePath"],
        "pollIntervalMs": config["pollIntervalMs"],
        "jobId": job_id,
    }
    return config, _report("realtime", json.dumps(payload))["result"]


def test_the_progress_driver_polls_the_urls_its_island_names(
    strict_csp_admin_app: FastAPI,
) -> None:
    """A polling-mode page arms its interval from the island's cadence and asks
    the island's prefix for the job state."""
    config, result = _realtime(strict_csp_admin_app)
    job_id = STRICT_CSP_ROUTE_URLS["/jobs/{job_id}"].rsplit("/", 1)[-1]
    polling = result["polling"]
    assert config["basePath"] == ""
    assert polling["intervalDelays"][0] == config["pollIntervalMs"]
    assert polling["fetches"] == [f"{config['basePath']}/jobs/api/job/{job_id}/state"]
    assert polling["badgeMode"] == "polling"


def test_the_progress_driver_streams_the_url_its_island_names(
    strict_csp_admin_app: FastAPI,
) -> None:
    """A realtime-mode page opens the same job's stream instead of polling."""
    config, result = _realtime(strict_csp_admin_app)
    job_id = STRICT_CSP_ROUTE_URLS["/jobs/{job_id}"].rsplit("/", 1)[-1]
    realtime = result["realtime"]
    assert realtime["eventSources"] == [
        f"{config['basePath']}/jobs/api/job/{job_id}/progress/stream"
    ]
    assert realtime["badgeMode"] == "realtime"


# ── htmx: Fleet console fragment swaps ──────────────────────────────────


def test_the_fleet_poll_preserves_interactive_table_state() -> None:
    """The real htmx swap updates both tables while preserving keyboard
    focus, the trend details' open state, and horizontal reading position."""
    mounted = _Mounted(_seeded_console_pool())
    initial = mounted.page()
    assert initial.status_code == 200
    trend = mounted.pool.scripts["FROM series s"]
    census = mounted.pool.scripts["AS draining_slots"]
    assert isinstance(trend, list) and isinstance(census, list)
    trend[0]["failed_count"] = 99
    census[0]["pending_count"] = 77
    census[0]["due_pending_count"] = 77
    mounted.bundle.fleet_snapshot_memo.invalidate()
    refreshed = mounted.client.get("/", headers={"HX-Request": "true"})
    assert refreshed.status_code == 200

    result = _report(
        "fleet-poll",
        json.dumps({"html": initial.text, "refreshed": refreshed.text}),
        disallow_codegen=False,
    )["result"]

    assert result["scrollPresent"] is True
    assert result["scrollTabIndex"] == "0"
    assert result["focusedBefore"] == "fleet-queue-scroll"
    assert result["bodyPresent"] is True
    assert result["focusedAfter"] == "fleet-queue-scroll"
    assert result["sameFocusNodeAfter"] is True
    assert result["detailsOpenAfter"] is True
    assert result["firstFailedAfter"] == "99"
    assert result["firstPendingAfter"] == "77 / 77"
    assert result["scrollLeftAfter"] == 40


def test_the_fleet_poll_preserves_truncation_link_focus_and_toggles_state() -> None:
    """Focusing the Insights link inside the truncation notice survives a real
    htmx poll tick, and the sibling state span toggles when the fleet crosses
    the 200-queue ceiling."""
    truncated_census = [_census_row(f"queue_{index:03d}") for index in range(201)]
    mounted = _Mounted(_fleet_pool(census=truncated_census))
    initial = mounted.page()
    assert initial.status_code == 200

    # Still truncated on the first poll tick: focus must stay on the Insights link.
    mounted.bundle.fleet_snapshot_memo.invalidate()
    refreshed_truncated = mounted.client.get("/", headers={"HX-Request": "true"})
    assert refreshed_truncated.status_code == 200

    # Drop below the ceiling on the second poll tick: state toggles to false.
    mounted.pool.scripts["AS draining_slots"] = [_census_row("queue_000")]
    mounted.bundle.fleet_snapshot_memo.invalidate()
    refreshed_untruncated = mounted.client.get("/", headers={"HX-Request": "true"})
    assert refreshed_untruncated.status_code == 200

    result = _report(
        "fleet-poll",
        json.dumps(
            {
                "html": initial.text,
                "refreshed": refreshed_truncated.text,
                "refreshedSecond": refreshed_untruncated.text,
                "focusTargetId": "fleet-queue-truncation-insights-link",
            }
        ),
        disallow_codegen=False,
    )["result"]

    assert result["focusedBefore"] == "fleet-queue-truncation-insights-link"
    assert result["focusedAfter"] == "fleet-queue-truncation-insights-link"
    assert result["sameFocusNodeAfter"] is True
    assert result["truncationStateBefore"] == "true"
    assert result["truncationStateAfter"] == "true"
    assert result["truncationStateAfterSecond"] == "false"


def test_a_timed_out_poll_degrades_visibly_and_recovers_on_the_next_tick() -> None:
    """A poll whose read timed out answers the branded 503, which real htmx
    refuses to swap. The page keeps the last good fleet and the chrome's alert
    reports the failure; the next successful tick removes it. Runs under the
    code-generation ban, so the notice is proven to need no dynamic code."""
    # Realtime mode: the served page carries the hx-get poll the scenario
    # drives, so the wiring under test is the page's own, never a harness
    # default.
    healthy = _Mounted(
        _fleet_pool(census=[_census_row("queue_alpha")]), redis_client=RedisProbe(reachable=True)
    )
    initial = healthy.page()
    assert initial.status_code == 200
    census = healthy.pool.scripts["AS draining_slots"]
    assert isinstance(census, list)
    census[0]["pending_count"] = 42
    census[0]["due_pending_count"] = 42
    healthy.bundle.fleet_snapshot_memo.invalidate()
    refreshed = healthy.client.get("/", headers={"HX-Request": "true"})
    assert refreshed.status_code == 200

    timing_out = _Mounted(
        _fleet_pool(failing_fragment="AS draining_slots"), redis_client=RedisProbe(reachable=True)
    )
    failure = timing_out.client.get("/", headers={"HX-Request": "true", "accept": "text/html"})
    assert failure.status_code == 503, failure.text[:200]

    result = _report(
        "htmx-poll-failure",
        json.dumps(
            {
                "html": initial.text,
                "refreshed": refreshed.text,
                "timeoutPage": failure.text,
                "watchedCellSelector": "#fleet-queue-scroll tbody tr td:nth-child(2)",
            }
        ),
    )["result"]

    assert result["before"] == {
        "bodyPresent": True,
        "noticePresent": False,
        "watchedCell": "0 / 0",
    }
    after_failure = result["afterFailure"]
    assert after_failure["bodyPresent"] is True, "the last good fragment must stay on screen"
    assert after_failure["watchedCell"] == "0 / 0"
    assert after_failure["noticePresent"] is True
    assert after_failure["noticeRole"] == "alert"
    assert after_failure["noticeIsFirstChild"] is True
    assert "Refresh failed" in after_failure["noticeText"]
    assert "503" in after_failure["noticeText"]
    assert after_failure["pageCarriesErrorPage"] is False, (
        "the 503 body must never be swapped into the page as content"
    )

    after_network_failure = result["afterNetworkFailure"]
    assert after_network_failure["bodyPresent"] is True
    assert after_network_failure["watchedCell"] == "0 / 0"
    assert "the server did not answer" in after_network_failure["noticeText"]

    assert result["xhrTimeout"] == 15000, (
        "htmx must apply the client request timeout from _base.html's htmx-config meta"
    )
    after_timeout = result["afterTimeout"]
    assert after_timeout["bodyPresent"] is True
    assert after_timeout["watchedCell"] == "0 / 0"
    assert "the request timed out" in after_timeout["noticeText"]

    after_swap = result["afterSwap"]
    assert after_swap["noticePresent"] is False, "recovered data removes the stale-data warning"
    assert after_swap["bodyPresent"] is True
    assert after_swap["watchedCell"] == "42 / 42", "the tick that recovered rendered the new data"


# ── htmx: the other polled pages degrade the same way ───────────────────


def _polled_pool(failing_fragment: str | None = None) -> StubPool:
    """The strict-CSP render tier's script set, optionally failing one read.

    The insights and queues pages' reads are the ones the strict-CSP response
    audit already serves; the render-only defaults merge FIRST because a
    statement can carry two known fragments and the specific one (a seeded
    read's own column alias) must answer before the audit's looser head.
    Failing one fragment stages a statement timeout at the transport.
    """
    scripts: dict[str, Any] = {**dict(RENDER_ONLY_SCRIPTS), **dict(_CSP_SCRIPTS)}
    if failing_fragment is None:
        return StubPool(scripts=scripts)
    return _FailingReadPool(
        scripts=scripts,
        failing_fragment=failing_fragment,
        failure=asyncpg.exceptions.QueryCanceledError,
    )


def _timed_out_page(url: str, failing_fragment: str) -> Any:
    """The branded 503 timeout page one poll tick of *url* receives."""
    timing_out = _Mounted(
        _polled_pool(failing_fragment=failing_fragment), redis_client=RedisProbe(reachable=True)
    )
    failure = timing_out.client.get(url, headers={"HX-Request": "true", "accept": "text/html"})
    assert failure.status_code == 503, failure.text[:300]
    return failure


def test_an_insights_poll_tick_that_times_out_degrades_visibly() -> None:
    """The insights page's own poll degrades under the ban like the fleet's.

    The page renders realtime mode's hx-get of its own URL (window and
    per_actor riding along), the timed-out tick answers the branded 503, the
    last good body stays on screen with the chrome alert above it, and the
    next good tick swaps the fresh snapshot in and removes the notice.
    """
    healthy = _Mounted(_polled_pool(), redis_client=RedisProbe(reachable=True))
    waits = healthy.pool.scripts["AS p50_wait_s"]
    assert isinstance(waits, list)
    waits.append(_wait_row("email_q", "clean", count=3, p50=1.0, p95=4.0, max_wait=9.0))
    healthy.bundle.fleet_snapshot_memo.invalidate()
    initial = healthy.client.get("/insights", headers={"accept": "text/html"})
    assert initial.status_code == 200, initial.text[:300]

    waits[0]["count"] = 7
    healthy.bundle.fleet_snapshot_memo.invalidate()
    refreshed = healthy.client.get("/insights", headers={"HX-Request": "true"})
    assert refreshed.status_code == 200, refreshed.text[:300]

    failure = _timed_out_page("/insights", failing_fragment="AS p50_wait_s")

    result = _report(
        "htmx-poll-failure",
        json.dumps(
            {
                "html": initial.text,
                "refreshed": refreshed.text,
                "timeoutPage": failure.text,
                "watchedCellSelector": "#insights-body tbody tr td:nth-child(3)",
            }
        ),
    )["result"]

    assert result["before"] == {"bodyPresent": True, "noticePresent": False, "watchedCell": "3"}
    after_failure = result["afterFailure"]
    assert after_failure["bodyPresent"] is True, "the last good snapshot must stay on screen"
    assert after_failure["watchedCell"] == "3", (
        "the stale wait counts stay readable during the outage"
    )
    assert after_failure["noticePresent"] is True
    assert after_failure["noticeRole"] == "alert"
    assert after_failure["noticeIsFirstChild"] is True
    assert "503" in after_failure["noticeText"]
    assert after_failure["pageCarriesErrorPage"] is False, (
        "the 503 body must never be swapped into the page as content"
    )

    after_swap = result["afterSwap"]
    assert after_swap["noticePresent"] is False
    assert after_swap["watchedCell"] == "7", "the tick that recovered rendered the fresh snapshot"


def test_a_queues_poll_tick_that_times_out_degrades_visibly() -> None:
    """The queues overview's poll degrades under the ban like the fleet's.

    The table partial carries realtime mode's hx-get of the overview page; a
    timed-out tick answers the branded 503 with no fragment to swap, the last
    good table stays readable behind the alert, and the next good tick swaps
    the fresh census in.
    """
    healthy = _Mounted(_polled_pool(), redis_client=RedisProbe(reachable=True))
    census = healthy.pool.scripts["SELECT queue, count(*) FILTER (WHERE status"]
    assert isinstance(census, list)
    census.append(_census_row("email_q", pending_count=3))
    initial = healthy.client.get("/queues", headers={"accept": "text/html"})
    assert initial.status_code == 200, initial.text[:300]

    census[0]["pending_count"] = 7
    refreshed = healthy.client.get("/queues", headers={"HX-Request": "true"})
    assert refreshed.status_code == 200, refreshed.text[:300]

    failure = _timed_out_page(
        "/queues", failing_fragment="SELECT queue, count(*) FILTER (WHERE status"
    )

    result = _report(
        "htmx-poll-failure",
        json.dumps(
            {
                "html": initial.text,
                "refreshed": refreshed.text,
                "timeoutPage": failure.text,
                # The Pending column: Queue, State, Retirement (the
                # queue-override lifecycle's column), Capacity, then Pending.
                "watchedCellSelector": "#queue-table-wrap tbody tr td:nth-child(5)",
            }
        ),
    )["result"]

    assert result["before"] == {"bodyPresent": True, "noticePresent": False, "watchedCell": "3"}
    after_failure = result["afterFailure"]
    assert after_failure["bodyPresent"] is True, "the last good table must stay on screen"
    assert after_failure["watchedCell"] == "3", "the stale census stays readable during the outage"
    assert after_failure["noticePresent"] is True
    assert after_failure["noticeRole"] == "alert"
    assert after_failure["noticeIsFirstChild"] is True
    assert "503" in after_failure["noticeText"]
    assert after_failure["pageCarriesErrorPage"] is False, (
        "the 503 body must never be swapped into the page as content"
    )

    after_swap = result["afterSwap"]
    assert after_swap["noticePresent"] is False
    assert after_swap["watchedCell"] == "7", "the tick that recovered rendered the fresh census"


# ── workflows.js ─────────────────────────────────────────────────────────


def test_the_workflow_run_machinery_boots_without_dynamic_codegen(
    strict_csp_admin_app: FastAPI,
) -> None:
    """The run page's machinery parses the boot island the page rendered and
    connects to the stream URL that island names, under the codegen ban."""
    page = _served_page(strict_csp_admin_app, "/workflows/{run_id}")
    island = page.island("wf-boot")
    config = json.loads(island)

    result = _report(
        "workflows",
        json.dumps(
            {
                "bootIsland": island,
                "statusClasses": page.island("taskq-status-classes"),
            }
        ),
    )["result"]

    assert result["boot"]["runId"] == config["runId"]
    assert result["boot"]["mermaid"].startswith("flowchart TD")
    assert result["eventSources"] == [config["streamUrl"]]
    # The graph renderer is absent in this harness (an air-gapped deployment's
    # shape): the page says so instead of rendering a blank box.
    assert result["streamState"] == "static"
    assert "graph renderer unavailable" in result["streamText"]


def test_the_workflow_run_rows_and_panel_work_under_the_no_codegen_ban() -> None:
    """Clicking a Nodes row and keyboard-activating its node button open the
    node detail panel under V8's literal dynamic-code-generation ban."""
    from ._fixtures import workflows_page_runtime_report_no_codegen

    facts = workflows_page_runtime_report_no_codegen()
    boot = facts["boot"]
    run_url = f"{boot['basePath']}/api/runs/{boot['runId']}"
    table = facts["nodesTable"]
    assert table["rowClickUrls"] == [f"{run_url}/nodes/solo"], table
    assert table["openerKeyUrls"] == [f"{run_url}/nodes/done"], table
    assert table["interactiveClickUrls"] == [], table
