"""The binding contract between the jobs page template and its Alpine components.

``alpine.min.js`` is the CSP build of Alpine 3.14.9: its evaluator resolves a
dot path through the component scope and never compiles an expression string,
so it needs no ``'unsafe-eval'`` under a strict host ``script-src 'self'``. The
price is that a directive holding anything else - a ternary, a comparison, a
call with arguments, an assignment - is not evaluated: the tab stops
highlighting and the toggle stops firing. Alpine logs a CSP interpretation
error, but the server render and ordinary component-only checks still pass.

These tests pin both halves of the contract against the real served page:

* every Alpine expression in the rendered ``/jobs`` document is a dot path
  (or the ``x-for`` collection form), so the evaluator can resolve it;
* every expression names a member the page's components actually expose, so
  the template cannot reference a getter or handler that does not exist.

The component objects are the real ones ``admin.js`` registers, driven under
Node (the repository's only JS runtime) with the *served* JSON islands as
their configuration. Only the DOM is stubbed, as in the sibling harnesses:
loading a DOM implementation would mean a new dependency, and the evaluator's
resolution rule is a documented one-line path walk - both facts are the reason
this pins resolution rather than driving a browser.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from collections.abc import Callable
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

import pytest

pytestmark = [pytest.mark.fastapi]

pytest.importorskip("fastapi")

ADMIN_JS = Path(__file__).resolve().parents[2] / "src" / "taskq" / "web" / "static" / "admin.js"

_DOT_PATH = re.compile(r"^[A-Za-z_$][\w$]*(?:\.[A-Za-z_$][\w$]*)*$")
_FOR_EXPRESSION = re.compile(r"^([A-Za-z_$][\w$]*) in ([A-Za-z_$][\w$]*(?:\.[A-Za-z_$][\w$]*)*)$")
_ALPINE_ATTRIBUTE = re.compile(r"^(?:x-[a-z:-]+|:[a-z-]+|@[a-z.-]+)$")
# Directives whose value is legitimately empty (they act on presence).
_VALUE_LESS_DIRECTIVES = ("x-cloak", "x-ignore", "x-transition")


def _requires_node() -> str:
    node = shutil.which("node")
    if node is None:
        if os.environ.get("CI"):
            pytest.fail(
                "node is not on PATH in CI: the jobs page binding contract would skip "
                "silently; the workflow's setup-node step is missing or broken"
            )
        pytest.skip("the components are driven under Node")
    return node


class _AlpineAttributes(HTMLParser):
    """Collects every Alpine directive an admin page carries (name, value)."""

    def __init__(self) -> None:
        super().__init__()
        self.attributes: list[tuple[str, str | None]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        for name, value in attrs:
            if _ALPINE_ATTRIBUTE.match(name):
                self.attributes.append((name, value))

    handle_startendtag = handle_starttag


def _alpine_attributes(html: str) -> list[tuple[str, str | None]]:
    parser = _AlpineAttributes()
    parser.feed(html)
    return parser.attributes


def _island(html: str, island_id: str) -> str:
    match = re.search(
        rf'<script id="{island_id}" type="application/json">(.*?)</script>', html, re.S
    )
    assert match is not None, f"the page must render the #{island_id} JSON island"
    return match.group(1)


def _jobs_page(make_app: Callable[..., Any]) -> str:
    response = make_app().get("/jobs")
    assert response.status_code == 200, response.text[:400]
    return response.text


def test_every_jobs_directive_is_a_csp_dot_path(make_app: Callable[..., Any]) -> None:
    """A directive the CSP evaluator cannot resolve leaves its control inert.
    Alpine logs the expression and element, but the server render and
    component-only checks still pass. The pinned contract is the documented
    CSP form - a dot path, or an ``x-for="item in collection"`` whose
    collection is one."""
    attributes = _alpine_attributes(_jobs_page(make_app))

    # Non-vacuity: the extractor must actually see the page's directives.
    names = {name for name, _ in attributes}
    assert {"x-data", "x-for", "x-text", "@click"} <= names, (
        f"the directive extractor found no page directives: {sorted(names)}"
    )
    assert len(attributes) >= 30, f"only {len(attributes)} directives collected"

    for name, value in attributes:
        if name == "x-for":
            assert value is not None and _FOR_EXPRESSION.match(value), (
                f"x-for={value!r} is not a CSP iteration binding "
                "'item in collection' - the CSP build rejects everything else"
            )
            continue
        if value is None or value == "":
            assert name.startswith(_VALUE_LESS_DIRECTIVES), (
                f"{name} carries no expression: a valueless directive is inert"
            )
            continue
        assert _DOT_PATH.match(value), (
            f"{name}={value!r} is not a dot path: the CSP evaluator resolves "
            "paths only, so this directive does not evaluate at runtime"
        )


_RESOLUTION_HARNESS = r"""
const fs = require("fs");
const src = fs.readFileSync(process.argv[process.argv.length - 2], "utf8");
const page = JSON.parse(process.argv[process.argv.length - 1]);

const components = {};
const islands = {
    "taskq-status-classes": { textContent: page.statusClasses },
    "taskq-job-config": { textContent: page.jobConfigIsland },
};
global.window = { htmx: {} };
global.document = {
    addEventListener(name, fn) { if (name === "alpine:init") fn(); },
    body: { addEventListener() {}, removeEventListener() {} },
    getElementById(id) { return islands[id] || null; },
    querySelector() { return null; },
    createElement() { return { querySelector() { return null; } }; },
};
global.Alpine = { data(name, factory) { components[name] = factory; } };
global.FormData = class { *[Symbol.iterator]() {} };
global.EventSource = class { addEventListener() {} close() {} };
global.setInterval = () => 1;
global.clearInterval = () => {};
global.fetch = () => ({ then() { return { then() { return { catch() {} }; } }; } });

new Function(src)();

// Every scope an expression can resolve in: the components the page's
// x-data roots name, and the per-option views its x-for bodies iterate.
const instances = Object.keys(components).map((name) => components[name]());
const optionScopes = [];
for (const instance of instances) {
    if (instance.statusOptions && instance.statusOptions.length) {
        optionScopes.push({ option: instance.statusOptions[0] });
    }
    for (const option of instance.selectedOptions || []) optionScopes.push({ option: option });
}

function resolve(scope, path) {
    return path.split(".").reduce(
        (value, key) => (value === null || value === undefined ? undefined : value[key]),
        scope,
    );
}

function resolvable(path) {
    for (const instance of instances) {
        if (resolve(instance, path) !== undefined) return true;
    }
    for (const scope of optionScopes) {
        if (resolve(scope, path) !== undefined) return true;
    }
    return false;
}

process.stdout.write(JSON.stringify({
    missingComponents: page.componentNames.filter((name) => typeof components[name] !== "function"),
    unresolved: page.expressions.filter((path) => !resolvable(path)),
    resolvedCount: page.expressions.filter((path) => resolvable(path)).length,
    expressionCount: page.expressions.length,
}));
"""


def test_every_jobs_directive_resolves_on_the_component(make_app: Callable[..., Any]) -> None:
    """The template may only name members ``admin.js`` actually exposes: a
    renamed getter or a typo'd handler is a directive the CSP build cannot
    resolve, leaving no tab highlight or an inert toggle even though every
    server-side render check passes."""
    node = _requires_node()
    html = _jobs_page(make_app)

    component_names: list[str] = []
    expressions: list[str] = []
    for name, value in _alpine_attributes(html):
        if value is None or value == "":
            continue
        if name == "x-data":
            component_names.append(value)
        elif name == "x-for":
            match = _FOR_EXPRESSION.match(value)
            assert match is not None, value
            expressions.append(match.group(2))
        else:
            expressions.append(value)
    assert component_names, "the page must wire its components through x-data"

    result = subprocess.run(  # noqa: S603  # Why: fixed argv, no shell; the harness and path are this module's own constants.
        [
            node,
            "-e",
            _RESOLUTION_HARNESS,
            "--",
            str(ADMIN_JS),
            json.dumps(
                {
                    "componentNames": component_names,
                    "expressions": expressions,
                    "jobConfigIsland": _island(html, "taskq-job-config"),
                    "statusClasses": _island(html, "taskq-status-classes"),
                }
            ),
        ],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, (
        f"the harness Node process exited {result.returncode}\n{result.stderr}"
    )
    outcome = json.loads(result.stdout)

    assert outcome["missingComponents"] == [], (
        f"x-data names no component admin.js registers: {outcome['missingComponents']}"
    )
    assert outcome["resolvedCount"] == outcome["expressionCount"] > 0, (
        "these directives name members no component exposes, so the CSP "
        f"evaluator would ignore them: {outcome['unresolved']}"
    )
