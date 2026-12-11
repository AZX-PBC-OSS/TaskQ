"""The directive-syntax contract on the rendered pages Alpine drives.

``alpine.min.js`` is the CSP build of Alpine 3.14.9: its evaluator resolves a
dot path through the component scope and never compiles an expression string,
so it needs no ``'unsafe-eval'`` under a strict host ``script-src 'self'``.
Any directive holding a ternary, comparison, call with arguments, or
assignment is rejected by the CSP evaluator at runtime.

This module pins the fast, zero-subprocess syntax half against the real
served responses (every expression-bearing directive is a dot path, ``x-for``
iteration binding, static ``x-ref`` identifier, or presence-only directive).
Both pages load the same ``admin.js`` and share the status combobox macro, so
both are held to it. End-to-end member resolution through the real vendored
``@alpinejs/csp`` evaluator lives in ``test_csp_runtime.py``.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any

import pytest

pytest.importorskip("fastapi")

from . import ServedPage  # Why: importorskip guard must precede.

pytestmark = [pytest.mark.fastapi]

_DOT_PATH = re.compile(r"^[A-Za-z_$][\w$]*(?:\.[A-Za-z_$][\w$]*)*$")
_REF_NAME = re.compile(r"^[A-Za-z_$][\w$]*$")
_FOR_EXPRESSION = re.compile(r"^([A-Za-z_$][\w$]*) in ([A-Za-z_$][\w$]*(?:\.[A-Za-z_$][\w$]*)*)$")
# Directives whose value is legitimately empty (they act on presence).
_VALUE_LESS_DIRECTIVES = ("x-cloak", "x-ignore", "x-transition")


def _served_page(make_app: Callable[..., Any], url: str) -> ServedPage:
    response = make_app().get(url)
    assert response.status_code == 200, response.text[:400]
    page = ServedPage()
    page.feed(response.text)
    page.close()
    return page


@pytest.mark.parametrize("url", ["/jobs", "/history"])
def test_every_served_directive_is_a_csp_dot_path(make_app: Callable[..., Any], url: str) -> None:
    """A directive the CSP evaluator cannot resolve leaves its control inert.
    Alpine logs the expression and element, but the server render and
    component-only checks still pass. The pinned contract is the documented
    CSP form - a dot path, a static ``x-ref`` name, or an
    ``x-for="item in collection"`` whose collection is a dot path."""
    attributes = _served_page(make_app, url).directives

    # Non-vacuity: the extractor must actually see the page's directives.
    names = {name for name, _ in attributes}
    assert {"x-data", "x-for", "x-text", "@click", "x-ref"} <= names, (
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
        if name == "x-ref":
            assert value is not None and _REF_NAME.match(value), (
                f"x-ref={value!r} must be a plain identifier ref name"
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
