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

Only the DOM is stubbed: a DOM implementation would mean a new dependency, and
what is under proof is each script's own behaviour. Node is the repository's
only JS runtime; the module skips on a developer machine without it and fails
in CI, where the workflow installs it.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from functools import cache
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from fastapi import FastAPI
from fastapi.testclient import TestClient

from . import ServedPage  # Why: importorskip guard must precede.
from ._fixtures import STRICT_CSP_ROUTE_URLS

pytestmark = [pytest.mark.fastapi]

_HARNESS = Path(__file__).with_name("strict_csp_runtime.js")
_STATIC_DIR = Path(__file__).resolve().parents[2] / "src" / "taskq" / "web" / "static"


def _served_page(strict_csp_admin_app: FastAPI, route: str) -> ServedPage:
    """The rendered page for one audited route, parsed for its script inputs."""
    url = STRICT_CSP_ROUTE_URLS[route]
    response = TestClient(strict_csp_admin_app).get(url)
    assert response.status_code == 200, f"{url} answered {response.status_code}"
    page = ServedPage()
    page.feed(response.text)
    return page


def _directive_payload(page: ServedPage) -> list[dict[str, str]]:
    """The page's directives as the harness consumes them (JSON key/value pairs)."""
    return [{"name": name, "value": value or ""} for name, value in page.directives]


@cache
def _report(scenario: str, payload_json: str) -> dict[str, Any]:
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
    result = subprocess.run(  # noqa: S603  # Why: fixed argv, no shell; the harness path and payload are this module's own.
        [
            node,
            "--disallow-code-generation-from-strings",
            str(_HARNESS),
            scenario,
            json.dumps(payload),
        ],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, (
        f"the {scenario} harness exited {result.returncode} under "
        f"--disallow-code-generation-from-strings\n{result.stderr}"
    )
    report: dict[str, Any] = json.loads(result.stdout)
    # A stage that threw is reported, never swallowed: name the stage and the
    # underlying error (an EvalError here IS the finding) before any assertion
    # on the scenario's outcome.
    assert report["errors"] == [], json.dumps(report["errors"], indent=2)
    return report


def _chrome() -> dict[str, Any]:
    return _report("chrome", "{}")["result"]


def _jobs(strict_csp_admin_app: FastAPI) -> tuple[ServedPage, dict[str, Any]]:
    """The served jobs page and its scenario report (one harness run shared)."""
    page = _served_page(strict_csp_admin_app, "/jobs")
    payload = {
        "statusClasses": page.island("taskq-status-classes"),
        "jobConfig": page.island("taskq-job-config"),
        "directives": _directive_payload(page),
    }
    return page, _report("alpine", json.dumps(payload))["result"]


# ── chrome.js ────────────────────────────────────────────────────────────


def test_the_theme_is_decided_before_the_first_paint() -> None:
    """Stored preference wins; otherwise the system preference decides, on the
    document element itself, before any paint."""
    assert _chrome()["prePaint"] == {
        "systemDarkNoPreference": True,
        "systemLightNoPreference": False,
        "storedDarkSystemLight": True,
        "storedLightSystemDark": False,
    }


def test_the_theme_toggle_switches_and_persists_the_operators_choice() -> None:
    """Clicking the toggle flips the theme and writes the next visit's
    preference; a browser with storage disabled still flips the page."""
    chrome = _chrome()
    assert chrome["toggle"] == {"darkBefore": True, "darkAfter": False, "stored": "light"}
    assert chrome["blockedStorage"]["darkAfter"] is True


def test_the_icon_boot_runs_at_dom_ready_and_after_every_htmx_swap() -> None:
    assert _chrome()["icons"] == 2


def test_the_destructive_actions_confirm_with_the_documented_prompts() -> None:
    """All three confirm shapes - deregister, rate-limit reset, and the
    data-confirm-label button - ask their exact question and cancel on
    dismissal; a form with no confirm contract submits untouched."""
    chrome = _chrome()
    assert chrome["confirms"] == [
        {"name": "deregister", "prompt": "Deregister billing?", "prevented": True},
        {
            "name": "rate-limit-reset",
            "prompt": "Reset rate limit bucket 'emails' to full capacity?",
            "prevented": True,
        },
        {"name": "job-cancel", "prompt": "Cancel job 123?", "prevented": True},
    ]
    assert chrome["unrelatedForm"] == {"prompts": 0, "prevented": False}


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


def test_the_status_combobox_selection_works_under_the_no_codegen_ban(
    strict_csp_admin_app: FastAPI,
) -> None:
    """Selection, chip removal, and the four presets run through the
    component's real handlers with the served island's starting selection."""
    page, jobs = _jobs(strict_csp_admin_app)
    config = json.loads(page.island("taskq-job-config"))
    selection = jobs["selection"]

    assert selection["displayBefore"] == "All statuses"
    # The served filter selects every status, so the chips row collapses into
    # the overflow badge.
    assert selection["showSelectedChipsBefore"] is False
    assert selection["showOverflowBadgeBefore"] is True
    assert selection["selectedAfterAdd"] == ["failed", "succeeded"]
    assert selection["displayAfterAdd"] == "failed, succeeded"
    # The checkbox list renders in the component's status order, not the
    # order the operator picked.
    assert selection["optionsSelected"] == ["succeeded", "failed"]
    assert selection["chipLabels"] == ["Remove failed", "Remove succeeded"]
    assert selection["selectedAfterRemove"] == ["succeeded"]
    assert selection["displayAfterRemove"] == "succeeded"
    assert selection["allCount"] == len(config["allStatuses"])
    assert selection["allText"] == "All statuses"
    assert selection["activeText"] == "3 selected"
    assert selection["terminalText"] == "5 selected"
    assert selection["noneText"] == "All statuses"
    assert selection["showSelectedChipsAfterNone"] is False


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
