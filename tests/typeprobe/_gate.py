"""The type-probe gate: every MUST_ERROR marker reds on both pinned
checkers, asserting the expected rule-ids per marker and failing on any
error outside the markers.

Every ``*_types.py`` corpus file under ``tests/typeprobe/`` is checked
under the pinned checkers (``pyright 1.1.414`` + ``ty 0.0.112`` — the
typeprobe dependency group). The gate fails unless every marker line:

1. produces at least one error diagnostic from each checker whose
   rule-id matches the marker's declared set — ``MUST_ERROR(rule-a,
   rule-b): prose`` — so an unrelated error cannot satisfy a marker, and
2. carries the rule-id declaration at all — a bare ``MUST_ERROR`` is a
   gate failure,

and unless the checkers emit no error anywhere outside a marker's
asserted span.

pyright runs under this directory's own ``pyrightconfig.json`` — the root
pyproject's ``tests`` executionEnvironment sets ``reportArgumentType =
false``, which would mute the argument-type violations these probes
verify.

The positive ``StepContext`` probe (``_positive_ctx_probe.py``) runs under
Pyright and must produce zero errors.

Run: ``uv run --no-sync python tests/typeprobe/_gate.py`` (the CI
``type-probes`` job's single step). Both checkers arrive with the
``typeprobe`` dependency group, which ``make install`` syncs into the
development environment.
"""

from __future__ import annotations

import json
import re  # Why: the marker's rule-id declaration is parsed from the trailing comment.
import subprocess  # Why: the gate is the checker invocation; fixed argv, the repo's own probe corpus.
import sys
from pathlib import Path

#: Pinned checker versions from the ``typeprobe`` dependency group.
PYRIGHT_VERSION = "1.1.414"
TY_VERSION = "0.0.112"

#: Auto-discovered type-probe corpus: every ``*_types.py`` module in this directory.
_CORPUS: tuple[str, ...] = tuple(sorted(p.name for p in Path(__file__).parent.glob("*_types.py")))
_REPO_ROOT = Path(__file__).resolve().parents[2]

#: The marker's rule-id declaration: ``MUST_ERROR(rule-a, rule-b)`` —
#: the rules any one of the checkers may be asserted against (pyright
#: and ty name the same violation differently; the marker lists both
#: vocabularies and the gate requires each checker to produce ≥1 error
#: whose rule is in the set).
_MARKER_RULES = re.compile(r"MUST_ERROR\(([^)]+)\)")


def _must_error_lines(source: str) -> list[tuple[frozenset[str], frozenset[int]]]:
    """The corpus's markers → (declared rule-ids, asserted line-span).

    Ruff format wraps long
    calls and leaves the trailing marker on the closing-paren line while
    the checker reports the violation at the argument inside the
    expression — so a marker asserts its innermost AST statement's whole
    span (every line of it), not the single line it happens to trail. A
    comment-only line is never a marker (prose names the convention
    too): the marker must trail code. A marker with no rule-id
    declaration is reported by the caller as its own failure (the
    assertion must name what it asserts)."""
    import ast

    tree = ast.parse(source)  # noqa: TID251  # Why: the typeprobe gate's marker parser — parsing the probe corpus's MUST_ERROR markers is its job, the ban's sanctioned-parser carve-out.
    # The module docstring's range is EXCLUDED: it names the convention
    # ("Each ``MUST_ERROR`` marker names...") — prose, never an asserted
    # line. A marker must be a comment attached to code (trailing) or a
    # standalone comment pointing down at the next statement.
    doc_end = 0
    if (
        tree.body
        and isinstance(tree.body[0], ast.Expr)
        and isinstance(tree.body[0].value, ast.Constant)
        and isinstance(tree.body[0].value.value, str)
    ):
        doc_end = tree.body[0].end_lineno or 0

    statements: list[ast.stmt] = [n for n in ast.walk(tree) if isinstance(n, ast.stmt)]
    decorators: list[ast.expr] = [
        dec
        for n in ast.walk(tree)
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
        for dec in n.decorator_list
    ]

    def _matching_decorator(lineno: int) -> ast.expr | None:
        """The decorator expression whose span contains *lineno* (1-based), if any."""
        best: ast.expr | None = None
        for dec in decorators:
            start = dec.lineno
            end = dec.end_lineno or dec.lineno
            if start <= lineno <= end and (
                best is None
                or (dec.lineno >= best.lineno and (dec.end_lineno or 0) <= (best.end_lineno or 0))
            ):
                best = dec
        return best

    def _innermost(lineno: int) -> ast.stmt | None:
        """The deepest statement whose span contains *lineno* (1-based)."""
        best: ast.stmt | None = None
        for node in statements:
            start = node.lineno
            end = node.end_lineno or node.lineno
            if start <= lineno <= end and (
                best is None
                or (node.lineno >= best.lineno and (node.end_lineno or 0) <= (best.end_lineno or 0))
            ):
                best = node
        return best

    markers: list[tuple[frozenset[str], frozenset[int]]] = []
    for i, line in enumerate(source.splitlines()):
        lineno = i + 1
        if lineno <= doc_end or "MUST_ERROR" not in line:
            continue
        if line.strip().startswith("#"):
            # A comment-only line is never a marker (prose names the
            # convention too): the marker must trail code — the asserted
            # statement is the one the comment's line falls inside.
            continue
        match = _MARKER_RULES.search(line)
        rules = (
            frozenset(r.strip() for r in match.group(1).replace(";", ",").split(",") if r.strip())
            if match
            else frozenset()
        )
        # A trailing marker on a decorator line belongs to that decorator
        # expression, never the enclosing function body (in Python's AST a
        # FunctionDef's lineno starts at `def`, so `_innermost` would otherwise
        # walk out to the outer function).
        decorator = _matching_decorator(lineno)
        if decorator is not None:
            span = frozenset(
                range(decorator.lineno, (decorator.end_lineno or decorator.lineno) + 1)
            )
            markers.append((rules, span))
            continue
        node = _innermost(lineno)
        if node is None:
            # A marker whose line no statement spans — keep the marker's
            # own line as the span so the gate reports it rather than
            # dropping it.
            markers.append((rules, frozenset({lineno})))
            continue
        span = frozenset(range(node.lineno, (node.end_lineno or node.lineno) + 1))
        markers.append((rules, span))
    return markers


def _pyright_errors(probe: Path) -> dict[int, set[str]]:
    out = subprocess.run(
        [
            "pyright",
            "--version",
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    assert PYRIGHT_VERSION in out, f"pyright must be pinned at {PYRIGHT_VERSION}, got {out!r}"
    proc = (
        subprocess.run(  # Why: fixed argv; the --outputjson machine format is the gate's contract.
            ["pyright", "--outputjson", "--project", str(probe.parent), str(probe)],
            capture_output=True,
            text=True,
            check=False,  # a non-zero exit is expected (the corpus must red)
            timeout=300,
        )
    )
    data = json.loads(proc.stdout)
    errors: dict[int, set[str]] = {}
    for diag in data.get("generalDiagnostics", []):
        if diag.get("severity") == "error":
            line = int(diag["range"]["start"]["line"]) + 1
            # A syntax diagnostic carries no rule id — recorded as "?"
            # (it can never satisfy a marker's rule assertion; the
            # marker must red on the semantic rule it names).
            errors.setdefault(line, set()).add(str(diag.get("rule") or "?"))
    return errors


def _ty_errors(probe_rel: str) -> dict[int, set[str]]:
    out = subprocess.run(
        ["ty", "--version"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    assert TY_VERSION in out, f"ty must be pinned at {TY_VERSION}, got {out!r}"
    proc = subprocess.run(
        # --config-file: the gate's own (empty) config — hermetic to the
        # box; without it ty's discovery adopts stray parent-directory
        # ty.toml files (a stale-tool-residue shape: a bisection leftover
        # in a scratch parent directory carrying a newer ty's
        # `return-type-inference` option crashed every probe on config
        # parse). The flag belongs to the check subcommand.
        [
            "ty",
            "check",
            "--config-file",
            "tests/typeprobe/ty.toml",
            probe_rel,
        ],
        capture_output=True,
        text=True,
        check=False,  # a non-zero exit is expected (the corpus must red)
        timeout=300,
        cwd=_REPO_ROOT,
    )
    errors: dict[int, set[str]] = {}
    pending_rule: str | None = None
    for line in proc.stdout.splitlines():
        # ty's diagnostic is two lines: 'error[rule]: message' then
        # '  --> path:line:col: ...' (the checker's human format, stable
        # across 0.0.x; the machine format has no stable flag yet).
        if line.lstrip().startswith("error[") and ":" in line:
            pending_rule = line.split("error[", 1)[1].split("]", 1)[0]
            continue
        stripped = line.strip()
        if pending_rule is not None and stripped.startswith("--> "):
            location = stripped[len("--> ") :]
            parts = location.split(":")
            if len(parts) >= 2 and parts[-2].isdigit():
                errors.setdefault(int(parts[-2]), set()).add(pending_rule)
            pending_rule = None
    return errors


def main() -> int:
    assert _CORPUS, "no *_types.py corpus files discovered under tests/typeprobe"
    total_musts = 0
    failures: list[str] = []
    positive = Path(__file__).parent / "_positive_ctx_probe.py"
    positive_errors = _pyright_errors(positive)
    if positive_errors:
        failures.append(
            "_positive_ctx_probe.py: the documented StepContext calls must pyright clean; "
            f"got errors on lines {sorted(positive_errors)}"
        )
    for corpus_name in _CORPUS:
        probe = Path(__file__).parent / corpus_name
        markers = _must_error_lines(probe.read_text())
        total_musts += len(markers)
        for rules, span in markers:
            if not rules:
                failures.append(
                    f"{corpus_name}:{min(span)}: the MUST_ERROR marker declares NO rule-ids — "
                    "the assertion must name the rules it asserts "
                    "(MUST_ERROR(rule-a, rule-b): prose)"
                )
        pyright_errors = _pyright_errors(probe)
        ty_errors = _ty_errors(str(probe.relative_to(_REPO_ROOT)))
        covered: set[int] = set()
        for _rules, span in markers:
            covered |= span
        for checker_name, errors, version in (
            ("pyright", pyright_errors, PYRIGHT_VERSION),
            ("ty", ty_errors, TY_VERSION),
        ):
            for rules, span in markers:
                produced: set[str] = set()
                for line in span:
                    produced |= errors.get(line, set())
                if not produced:
                    failures.append(
                        f"{corpus_name}:{min(span)}: {checker_name} {version} did NOT flag the "
                        f"MUST_ERROR probe (the Any leak ships)"
                    )
                elif rules and not (produced & rules):
                    failures.append(
                        f"{corpus_name}:{min(span)}: {checker_name} {version} flagged the marker with "
                        f"the WRONG rule — got {', '.join(sorted(produced))}, the marker asserts "
                        f"{', '.join(sorted(rules))} (a stray unrelated error must not "
                        "satisfy the probe)"
                    )
                    # any error outside a marker's asserted span is a failure — a
            # green-surface regression or an unasserted red.
            for line, rules in sorted(errors.items()):
                if line not in covered:
                    failures.append(
                        f"{corpus_name}:{line}: {checker_name} {version} emits an error OUTSIDE "
                        f"the MUST_ERROR markers ({', '.join(sorted(rules))}) — the corpus's "
                        "clean lines must stay clean (a green-surface regression), and every "
                        "asserted red must wear its marker"
                    )
    assert total_musts, "the probe corpus carries no MUST_ERROR markers — the gate cannot fail"
    if failures:
        print("THE TYPE GATE REDS — a typed door leaks, a rule-id lies, or a clean line redded:")
        for failure in failures:
            print(f"  {failure}")
        return 1
    print(
        f"the type gate holds: every MUST_ERROR marker ({total_musts}) reds on "
        f"pyright {PYRIGHT_VERSION} AND ty {TY_VERSION} with its DECLARED rule-ids, "
        "and no error falls outside the markers; the positive StepContext probe is clean"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
