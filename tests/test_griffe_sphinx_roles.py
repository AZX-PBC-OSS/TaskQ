"""Behavioural tests for Sphinx inline role normalization in Griffe docstrings."""

from __future__ import annotations

from pathlib import Path
from typing import Any, cast

import griffe
import pytest
from mkdocs.config import load_config

REPO_ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture(scope="module")
def configured_griffe_extensions() -> griffe.Extensions:
    """Load the Griffe extensions wired in ``mkdocs.yml``."""
    with pytest.MonkeyPatch.context() as mp:
        mp.chdir(REPO_ROOT)
        cfg = load_config(str(REPO_ROOT / "mkdocs.yml"))
        mkdocstrings_plugin = cast(Any, cfg.plugins["mkdocstrings"])
        py_options = cast(dict[str, Any], mkdocstrings_plugin.config.handlers["python"]["options"])
        ext_specs = cast(list[str | dict[str, Any]], py_options.get("extensions", []))
        return griffe.load_extensions(*ext_specs)


def _load_fixture_package(
    tmp_path: Path,
    extensions: griffe.Extensions,
    files: dict[str, str],
) -> griffe.Module:
    pkg_dir = tmp_path / "sample_pkg"
    pkg_dir.mkdir()
    for rel_path, content in files.items():
        target = pkg_dir / rel_path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")

    loaded = griffe.load("sample_pkg", search_paths=[tmp_path], extensions=extensions)
    assert isinstance(loaded, griffe.Module)
    return loaded


def test_root_package_docstring_normalizes_sphinx_roles(
    tmp_path: Path,
    configured_griffe_extensions: griffe.Extensions,
) -> None:
    """Root package docstrings normalize through the ``on_package`` hook."""
    pkg = _load_fixture_package(
        tmp_path,
        configured_griffe_extensions,
        {
            "__init__.py": (
                '"""Package root referencing :class:`taskq.exceptions.SignalTimeoutError`,\n'
                ":func:`~taskq.workflows.run`, and\n"
                ":meth:`WorkflowSql.build <taskq.workflows._sql.WorkflowSql.build>`.\n"
                '"""\n'
            ),
        },
    )

    assert pkg.docstring is not None
    assert pkg.docstring.value == (
        "Package root referencing `taskq.exceptions.SignalTimeoutError`,\n"
        "`run`, and\n"
        "`WorkflowSql.build`."
    )


@pytest.mark.parametrize(
    ("role_expr", "expected"),
    [
        (":class:`taskq.exceptions.SignalTimeoutError`", "`taskq.exceptions.SignalTimeoutError`"),
        (":func:`taskq.workflows.run`", "`taskq.workflows.run`"),
        (":meth:`FlowRunner.drive`", "`FlowRunner.drive`"),
        (":attr:`ActorRef.dependencies`", "`ActorRef.dependencies`"),
        (":mod:`taskq.workflows`", "`taskq.workflows`"),
        (":data:`DEFAULT_TIMEOUT`", "`DEFAULT_TIMEOUT`"),
        (":exc:`ValueError`", "`ValueError`"),
        (":obj:`taskq.TaskQ`", "`taskq.TaskQ`"),
        (":const:`MAX_FAN_IN`", "`MAX_FAN_IN`"),
        (":py:class:`~taskq.exceptions.SignalTimeoutError`", "`SignalTimeoutError`"),
        (":py:func:`~taskq.workflows.run`", "`run`"),
        (":py:meth:`~taskq.client.JobsClient.enqueue`", "`enqueue`"),
        (":py:attr:`~taskq.actor.ActorRef.name`", "`name`"),
        (":py:mod:`~taskq.ratelimit.refs`", "`refs`"),
        (":py:data:`~taskq.auth.DEFAULT_TIMEOUT`", "`DEFAULT_TIMEOUT`"),
        (":py:exc:`~taskq.exceptions.RetryAfter`", "`RetryAfter`"),
        (":py:obj:`~taskq.TaskQ`", "`TaskQ`"),
        (":py:const:`~taskq.limits.CAP`", "`CAP`"),
        (":class:`~PlainName`", "`PlainName`"),
        (
            ":meth:`JobsClient.enqueue(ref, payload) <taskq.client.JobsClient.enqueue>`",
            "`JobsClient.enqueue(ref, payload)`",
        ),
        (":meth:`RetryAfter<taskq.exceptions.RetryAfter>`", "`RetryAfter`"),
        (":func:`Wait signal   <taskq.workflows.wait_signal>`", "`Wait signal`"),
    ],
)
def test_member_docstrings_normalize_all_role_kinds(
    tmp_path: Path,
    configured_griffe_extensions: griffe.Extensions,
    role_expr: str,
    expected: str,
) -> None:
    """Every supported Sphinx role form normalizes to Markdown inline code on members."""
    pkg = _load_fixture_package(
        tmp_path,
        configured_griffe_extensions,
        {
            "__init__.py": '"""Root."""\n',
            "sub.py": (
                f'"""Submodule with {role_expr}."""\n\n'
                "class Demo:\n"
                f'    """Class with {role_expr}."""\n\n'
                "    flag: int = 1\n"
                f'    """Attribute with {role_expr}."""\n\n'
                "    def method(self) -> None:\n"
                f'        """Method with {role_expr}."""\n\n'
                "def helper() -> None:\n"
                f'    """Function with {role_expr}."""\n'
            ),
        },
    )

    sub = pkg.members["sub"]
    demo = sub.members["Demo"]
    expected_by_member = [
        (sub, f"Submodule with {expected}."),
        (demo, f"Class with {expected}."),
        (demo.members["flag"], f"Attribute with {expected}."),
        (demo.members["method"], f"Method with {expected}."),
        (sub.members["helper"], f"Function with {expected}."),
    ]
    for member, expected_doc in expected_by_member:
        assert member.docstring is not None
        assert member.docstring.value == expected_doc


def test_multiline_sphinx_roles_normalize_across_line_breaks(
    tmp_path: Path,
    configured_griffe_extensions: griffe.Extensions,
) -> None:
    """Roles wrapped across lines normalize cleanly without stray line breaks."""
    pkg = _load_fixture_package(
        tmp_path,
        configured_griffe_extensions,
        {
            "__init__.py": '"""Root."""\n',
            "wrapped.py": (
                "def fn() -> None:\n"
                '    """Passes to :class:`~taskq.workflows.api._runner.\n'
                "    FlowRunner` and :func:`taskq.ratelimit\n"
                "    ._redis_utils.with_pg_fallback` or\n"
                "    :meth:`JobsClient.enqueue(ref,\n"
                "    payload) <taskq.client.JobsClient.enqueue>`.\n"
                '    """\n'
            ),
        },
    )

    fn = pkg.members["wrapped"].members["fn"]
    assert fn.docstring is not None
    assert fn.docstring.value == (
        "Passes to `FlowRunner` and `taskq.ratelimit._redis_utils.with_pg_fallback` or\n"
        "`JobsClient.enqueue(ref, payload)`."
    )


def test_fenced_code_blocks_and_plain_colons_remain_untouched(
    tmp_path: Path,
    configured_griffe_extensions: griffe.Extensions,
) -> None:
    """Backtick and tilde fences preserve literal Sphinx syntax; non-role colons stay intact."""
    pkg = _load_fixture_package(
        tmp_path,
        configured_griffe_extensions,
        {
            "__init__.py": '"""Root."""\n',
            "fences.py": (
                "def fn() -> None:\n"
                '    """Before :class:`~pkg.Alpha` and ``taskq:global:queue:``.\n'
                "\n"
                "    ```python\n"
                "    # :class:`KeepBacktickFence`\n"
                "    ```\n"
                "\n"
                "    Between :func:`~pkg.Beta`.\n"
                "\n"
                "    ~~~rst\n"
                "    :meth:`KeepTildeFence`\n"
                "    ~~~\n"
                "\n"
                "    After :attr:`pkg.Gamma`.\n"
                '    """\n'
            ),
        },
    )

    fn = pkg.members["fences"].members["fn"]
    assert fn.docstring is not None
    assert fn.docstring.value == (
        "Before `Alpha` and ``taskq:global:queue:``.\n"
        "\n"
        "```python\n"
        "# :class:`KeepBacktickFence`\n"
        "```\n"
        "\n"
        "Between `Beta`.\n"
        "\n"
        "~~~rst\n"
        ":meth:`KeepTildeFence`\n"
        "~~~\n"
        "\n"
        "After `pkg.Gamma`."
    )
