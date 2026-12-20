"""Select test modules whose items can match a pytest marker expression.

CI lanes that run ``pytest --fail-on-skip`` with a subset of optional extras
cannot invoke pytest on the whole ``tests/`` tree without module paths: pytest
imports every discovered test module during collection before evaluating
``-m``, so module-level ``pytest.importorskip`` calls in unrelated extra suites
record collection skips and fail the lane before deselection runs.

This script walks the default test tree statically and prints only the module
paths that contain at least one test item matching the marker expression.
Unrelated extras stay out of collection, while every selected module still
collects and runs under ``--fail-on-skip`` so genuine missing-extra or runtime
skips fail closed.

Dedicated opt-in directories (``tests/e2e``, ``tests/otel_validation``,
``tests/system_e2e``, and ``tests/typeprobe``) are excluded, matching
``scripts/ci_shard.py``.

Usage: ``python scripts/ci_marked_modules.py -m "(otel and not prometheus) and not load_sensitive"``
"""

from __future__ import annotations

import argparse
import ast
import sys
from collections.abc import Sequence
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TESTS = ROOT / "tests"

#: Nested directories owned exclusively by opt-in lanes or non-pytest probes.
_EXCLUDED_DIRS = frozenset({"e2e", "otel_validation", "system_e2e", "typeprobe"})


def _validate_expr(node: ast.AST) -> None:
    """Reject expression nodes outside pytest's boolean marker grammar."""
    if isinstance(node, ast.Expression):
        _validate_expr(node.body)
        return
    if isinstance(node, ast.BoolOp) and isinstance(node.op, (ast.And, ast.Or)):
        for value in node.values:
            _validate_expr(value)
        return
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not):
        _validate_expr(node.operand)
        return
    if isinstance(node, ast.Name):
        return
    raise ValueError(f"Unsupported marker expression syntax: {ast.dump(node)}")


def _parse_expr(marker_expr: str) -> ast.Expression:
    stripped = marker_expr.strip()
    if not stripped:
        raise ValueError("Marker expression must not be empty")
    try:
        parsed = ast.parse(stripped, mode="eval")
    except SyntaxError as exc:
        raise ValueError(f"Invalid marker expression {marker_expr!r}: {exc.msg}") from exc
    _validate_expr(parsed)
    return parsed


def _marks_in(node: ast.AST) -> set[str]:
    """Return all ``pytest.mark.<name>`` marker names referenced in *node*."""
    return {
        child.attr
        for child in ast.walk(node)
        if isinstance(child, ast.Attribute)
        and isinstance(child.value, ast.Attribute)
        and child.value.attr == "mark"
        and isinstance(child.value.value, ast.Name)
        and child.value.value.id == "pytest"
    }


def _matches(node: ast.AST, marks: set[str]) -> bool:
    """Evaluate a validated boolean marker expression against *marks*."""
    if isinstance(node, ast.Expression):
        return _matches(node.body, marks)
    if isinstance(node, ast.BoolOp):
        combine = all if isinstance(node.op, ast.And) else any
        return combine(_matches(value, marks) for value in node.values)
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not):
        return not _matches(node.operand, marks)
    if isinstance(node, ast.Name):
        return node.id in marks
    raise ValueError(f"Unsupported marker expression syntax: {ast.dump(node)}")


def _item_marks(path: Path) -> list[set[str]]:
    """Return the effective marker sets for every test item declared in *path*."""
    tree = ast.parse(path.read_text(encoding="utf-8"), str(path))
    module_marks: set[str] = set()
    for stmt in tree.body:
        if isinstance(stmt, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == "pytestmark" for target in stmt.targets
        ):
            module_marks = _marks_in(stmt.value)

    items: list[set[str]] = []

    def add_function(fn: ast.FunctionDef | ast.AsyncFunctionDef, base: set[str]) -> None:
        own = set(base)
        param_variants: list[set[str]] = []
        for decorator in fn.decorator_list:
            if (
                isinstance(decorator, ast.Call)
                and isinstance(decorator.func, ast.Attribute)
                and decorator.func.attr == "parametrize"
            ):
                for sub in ast.walk(decorator):
                    if (
                        isinstance(sub, ast.Call)
                        and isinstance(sub.func, ast.Attribute)
                        and sub.func.attr == "param"
                    ):
                        param_variants.extend(
                            _marks_in(kw.value) for kw in sub.keywords if kw.arg == "marks"
                        )
            else:
                own |= _marks_in(decorator)
        items.append(own)
        items.extend(own | variant for variant in param_variants)

    for stmt in tree.body:
        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)) and stmt.name.startswith(
            "test_"
        ):
            add_function(stmt, module_marks)
        elif isinstance(stmt, ast.ClassDef) and stmt.name.startswith("Test"):
            class_marks = set(module_marks).union(
                *(_marks_in(decorator) for decorator in stmt.decorator_list)
            )
            methods = [
                member
                for member in stmt.body
                if isinstance(member, (ast.FunctionDef, ast.AsyncFunctionDef))
                and member.name.startswith("test_")
            ]
            for method in methods:
                add_function(method, class_marks)
            if not methods:
                items.append(class_marks)

    return items


def select_modules(
    marker_expr: str,
    *,
    tests_root: Path = TESTS,
    base_dir: Path | None = None,
) -> list[Path]:
    """Return sorted unique test module paths under *tests_root* matching *marker_expr*."""
    parsed = _parse_expr(marker_expr)
    resolved_tests = tests_root.resolve()
    if not resolved_tests.is_dir():
        raise ValueError(f"Tests root does not exist or is not a directory: {tests_root}")

    output_base = base_dir.resolve() if base_dir is not None else resolved_tests.parent
    selected: list[Path] = []
    for path in sorted(resolved_tests.rglob("test_*.py")):
        rel_in_tests = path.relative_to(resolved_tests)
        if _EXCLUDED_DIRS.intersection(rel_in_tests.parts[:-1]):
            continue
        if any(_matches(parsed, marks) for marks in _item_marks(path)):
            try:
                selected.append(path.relative_to(output_base))
            except ValueError:
                selected.append(path)
    return selected


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Print test module paths whose items can match a pytest marker expression."
    )
    parser.add_argument(
        "-m",
        "--marker-expr",
        required=True,
        help="Boolean pytest marker expression (supports and, or, not, parentheses, and marker names).",
    )
    parser.add_argument(
        "--tests-root",
        type=Path,
        default=TESTS,
        help="Root directory of the test suite (defaults to repository tests/).",
    )
    args = parser.parse_args(argv)

    try:
        modules = select_modules(args.marker_expr, tests_root=args.tests_root)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    if not modules:
        print(
            f"error: no test modules under {args.tests_root} matched {args.marker_expr!r}",
            file=sys.stderr,
        )
        return 1

    for path in modules:
        print(path.as_posix())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
