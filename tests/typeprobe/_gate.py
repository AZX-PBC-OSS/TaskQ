"""The type-probe gate: every MUST_ERROR marker reds on both pinned
checkers, asserting the expected rule-ids per marker and failing on any
error outside the markers.

Every ``*_types.py`` corpus file under ``tests/typeprobe/`` is checked
under the pinned checkers from ``[dependency-groups].typeprobe`` in
``pyproject.toml``. The gate fails unless every marker line:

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

The positive ``StepContext`` probe (``_positive_ctx_probe.py``) is checked
by both Pyright and ty and must produce zero errors from either checker.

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
import tomllib
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
_MANIFEST_PATH = _REPO_ROOT / "pyproject.toml"

#: Auto-discovered type-probe corpus: every ``*_types.py`` module in this directory.
_CORPUS: tuple[str, ...] = tuple(sorted(p.name for p in Path(__file__).parent.glob("*_types.py")))

#: An exact dependency pin in ``[dependency-groups].typeprobe``.
_EXACT_PIN = re.compile(
    r"^(?P<name>[A-Za-z0-9][A-Za-z0-9._-]*)(?:\[[^\]]+\])?==(?P<version>[A-Za-z0-9._+-]+)$"
)


def _parse_typeprobe_pins(manifest_text: str) -> tuple[str, str]:
    """Return the exact pyright and ty pins from ``[dependency-groups].typeprobe``.

    Fails closed when the manifest or group is missing, an entry is not an
    exact ``==`` pin, a package is pinned more than once, or either checker
    is absent.
    """
    try:
        data = tomllib.loads(manifest_text)
    except tomllib.TOMLDecodeError as exc:
        raise ValueError(f"pyproject.toml is not valid TOML: {exc}") from exc
    groups = data.get("dependency-groups")
    if not isinstance(groups, dict):
        raise ValueError("pyproject.toml has no [dependency-groups] table")
    entries = groups.get("typeprobe")
    if not isinstance(entries, list):
        raise ValueError("pyproject.toml has no [dependency-groups].typeprobe list")
    pins: dict[str, str] = {}
    for entry in entries:
        if not isinstance(entry, str):
            raise ValueError(f"typeprobe entry must be a string, got {entry!r}")
        match = _EXACT_PIN.fullmatch(entry.strip())
        if match is None:
            raise ValueError(
                f"typeprobe entry {entry!r} is not an exact == pin (expected 'name==version')"
            )
        name = match.group("name").lower().replace("_", "-")
        if name in pins:
            raise ValueError(f"typeprobe pins {name} more than once")
        pins[name] = match.group("version")
    missing = [name for name in ("pyright", "ty") if name not in pins]
    if missing:
        raise ValueError(f"typeprobe group is missing exact pins for: {', '.join(missing)}")
    return pins["pyright"], pins["ty"]


#: Pinned checker versions read from ``[dependency-groups].typeprobe``.
PYRIGHT_VERSION, TY_VERSION = _parse_typeprobe_pins(_MANIFEST_PATH.read_text(encoding="utf-8"))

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


#: Timeout in seconds for each checker's ``--version`` identity check.
_VERSION_CHECK_TIMEOUT_S: float = 30.0


def _run_version_check(checker: str) -> str:
    """Run ``<checker> --version`` with a bounded timeout and fail closed on error."""
    try:
        proc = subprocess.run(
            [checker, "--version"],
            capture_output=True,
            text=True,
            check=False,
            timeout=_VERSION_CHECK_TIMEOUT_S,
        )
    except subprocess.TimeoutExpired as exc:
        stderr_raw = exc.stderr
        if isinstance(stderr_raw, bytes):
            stderr_text = stderr_raw.decode("utf-8", errors="replace").strip()
        elif isinstance(stderr_raw, str):
            stderr_text = stderr_raw.strip()
        else:
            stderr_text = ""
        detail = stderr_text or "(empty stderr)"
        raise RuntimeError(
            f"{checker} --version timed out after {_VERSION_CHECK_TIMEOUT_S:g}s; stderr: {detail}"
        ) from exc
    if proc.returncode != 0:
        detail = proc.stderr.strip() or "(empty stderr)"
        raise RuntimeError(
            f"{checker} --version exited abnormally with code {proc.returncode}; stderr: {detail}"
        )
    return proc.stdout


def _verify_pyright_version() -> str:
    """Verify installed pyright matches ``PYRIGHT_VERSION`` and return the pin."""
    out = _run_version_check("pyright")
    if out.strip() != f"pyright {PYRIGHT_VERSION}":
        raise RuntimeError(f"pyright must be pinned at {PYRIGHT_VERSION}, got {out!r}")
    return PYRIGHT_VERSION


def _verify_ty_version() -> str:
    """Verify installed ty matches ``TY_VERSION`` and return the pin."""
    out = _run_version_check("ty")
    if out.strip().split(maxsplit=2)[:2] != ["ty", TY_VERSION]:
        raise RuntimeError(f"ty must be pinned at {TY_VERSION}, got {out!r}")
    return TY_VERSION


def _verify_checker_versions() -> tuple[str, str]:
    """Verify both pinned checkers once before running the probe corpus."""
    return _verify_pyright_version(), _verify_ty_version()


def _parse_pyright_json(stdout: str, stderr: str) -> dict[int, set[str]]:
    """Extract ``severity == "error"`` diagnostics from pyright's JSON output.

    Raises ``RuntimeError`` with pyright's stderr attached when stdout is not a
    valid JSON object carrying a list-valued ``generalDiagnostics`` field or an
    error diagnostic is missing its start line.
    """
    stderr_detail = stderr.strip() or "(empty stderr)"
    try:
        document = json.loads(stdout)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"pyright emitted invalid JSON: {exc}; stderr: {stderr_detail}") from exc
    if not isinstance(document, dict):
        raise RuntimeError(
            f"pyright emitted malformed JSON (not an object); stderr: {stderr_detail}"
        )
    if "generalDiagnostics" not in document:
        raise RuntimeError(
            f"pyright emitted malformed JSON (missing generalDiagnostics); stderr: {stderr_detail}"
        )
    diagnostics = document["generalDiagnostics"]
    if not isinstance(diagnostics, list):
        raise RuntimeError(
            "pyright emitted malformed JSON (generalDiagnostics is not a list); "
            f"stderr: {stderr_detail}"
        )
    errors: dict[int, set[str]] = {}
    for diag in diagnostics:
        if not isinstance(diag, dict):
            raise RuntimeError(
                "pyright emitted malformed JSON (diagnostic is not an object); "
                f"stderr: {stderr_detail}"
            )
        if diag.get("severity") != "error":
            continue
        try:
            line = int(diag["range"]["start"]["line"]) + 1
        except (KeyError, TypeError, ValueError) as exc:
            raise RuntimeError(
                "pyright emitted malformed JSON (error diagnostic has no start line): "
                f"{diag!r}; stderr: {stderr_detail}"
            ) from exc
        # A syntax diagnostic carries no rule id; record "?" so it can never
        # satisfy a marker's semantic rule assertion.
        errors.setdefault(line, set()).add(str(diag.get("rule") or "?"))
    return errors


def _pyright_errors(probe: Path) -> dict[int, set[str]]:
    proc = (
        subprocess.run(  # Why: fixed argv; the --outputjson machine format is the gate's contract.
            ["pyright", "--outputjson", "--project", str(probe.parent), str(probe)],
            capture_output=True,
            text=True,
            check=False,  # a non-zero exit is expected (the corpus must red)
            timeout=300,
        )
    )
    if proc.returncode not in (0, 1):
        detail = proc.stderr.strip() or "(empty stderr)"
        raise RuntimeError(
            f"pyright exited abnormally with code {proc.returncode}; stderr: {detail}"
        )
    return _parse_pyright_json(proc.stdout, proc.stderr)


def _parse_ty_sarif(stdout: str, stderr: str) -> dict[int, set[str]]:
    """Extract ``level == "error"`` diagnostics from ty's SARIF output.

    Raises ``RuntimeError`` with ty's stderr attached when stdout is not valid
    SARIF or a result is missing its 1-based ``startLine``.
    """
    stderr_detail = stderr.strip() or "(empty stderr)"
    try:
        document = json.loads(stdout)
    except json.JSONDecodeError as exc:
        raise RuntimeError(
            f"ty emitted invalid SARIF JSON: {exc}; stderr: {stderr_detail}"
        ) from exc
    if not isinstance(document, dict):
        raise RuntimeError(f"ty emitted malformed SARIF (not an object); stderr: {stderr_detail}")
    runs = document.get("runs")
    if not isinstance(runs, list) or not runs:
        raise RuntimeError(f"ty emitted malformed SARIF (missing runs); stderr: {stderr_detail}")
    errors: dict[int, set[str]] = {}
    for run in runs:
        if not isinstance(run, dict) or not isinstance(run.get("results"), list):
            raise RuntimeError(
                f"ty emitted malformed SARIF (run has no results list); stderr: {stderr_detail}"
            )
        for result in run["results"]:
            if not isinstance(result, dict):
                raise RuntimeError(
                    f"ty emitted malformed SARIF (result is not an object); stderr: {stderr_detail}"
                )
            if result.get("level") != "error":
                continue
            locations = result.get("locations")
            try:
                region = locations[0]["physicalLocation"]["region"]
                start_line = int(region["startLine"])
            except (IndexError, KeyError, TypeError, ValueError) as exc:
                raise RuntimeError(
                    "ty emitted malformed SARIF (error result has no startLine): "
                    f"{result!r}; stderr: {stderr_detail}"
                ) from exc
            errors.setdefault(start_line, set()).add(str(result.get("ruleId") or "?"))
    return errors


def _ty_errors(probe_rel: str) -> dict[int, set[str]]:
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
            "--output-format",
            "sarif",
            probe_rel,
        ],
        capture_output=True,
        text=True,
        check=False,  # a non-zero exit is expected (the corpus must red)
        timeout=300,
        cwd=_REPO_ROOT,
    )
    if proc.returncode not in (0, 1):
        detail = proc.stderr.strip() or "(empty stderr)"
        raise RuntimeError(
            f"ty check exited abnormally with code {proc.returncode}; stderr: {detail}"
        )
    return _parse_ty_sarif(proc.stdout, proc.stderr)


def main() -> int:
    assert _CORPUS, "no *_types.py corpus files discovered under tests/typeprobe"
    pyright_version, ty_version = _verify_checker_versions()
    total_musts = 0
    failures: list[str] = []
    positive = Path(__file__).parent / "_positive_ctx_probe.py"
    positive_pyright_errors = _pyright_errors(positive)
    positive_ty_errors = _ty_errors(str(positive.relative_to(_REPO_ROOT)))
    for checker_name, errors, version in (
        ("pyright", positive_pyright_errors, pyright_version),
        ("ty", positive_ty_errors, ty_version),
    ):
        if errors:
            failures.append(
                "_positive_ctx_probe.py: the documented StepContext calls must pass "
                f"{checker_name} {version} clean; got errors on lines {sorted(errors)}"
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
            ("pyright", pyright_errors, pyright_version),
            ("ty", ty_errors, ty_version),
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
        f"pyright {pyright_version} AND ty {ty_version} with its DECLARED rule-ids, "
        "and no error falls outside the markers; the positive StepContext probe is clean"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
