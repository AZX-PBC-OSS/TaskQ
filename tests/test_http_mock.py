"""The multi-stack HTTP mock actually intercepts every installed stack.

``tests/http_mock.mock_http`` exists because the test environment carries two
httpcore-backed client stacks (``httpx`` from the dev group, ``httpx2`` from
``taskq[oidc]``), and stock ``respx`` patches ``httpcore`` only. A declared
target list proves nothing on its own; this pin makes one real request on every
installed stack and asserts each one reached the same route table.
"""

import importlib

import pytest


def test_mock_http_intercepts_every_installed_stack() -> None:
    pytest.importorskip("respx")

    from tests.http_mock import installed_stacks, mock_http, stacks_for

    stacks = installed_stacks()
    assert "httpx2" in stacks, "httpx2 is expected in every CI leg via the dev group"

    url = "https://stack-coverage.test.invalid/interception"
    with mock_http() as router:
        router.get(url).mock(return_value=importlib.import_module("httpx").Response(200))
        for name in sorted(stacks):
            with importlib.import_module(name).Client() as client:
                assert client.get(url).status_code == 200, f"{name} was not intercepted"
        assert stacks_for(url) == set(stacks), (
            f"expected every installed stack {sorted(stacks)} to reach the mock, "
            f"got {sorted(stacks_for(url))}"
        )
