"""The type-probe gate: every MUST_ERROR marker reds on both pinned
checkers — asserting the expected rule-ids per marker, and failing on any
error outside the markers.

The probe corpus (``*_negative_types.py``) names the wrong-shape
calls the typed-doors law (build-protocol §7b: "the negative probes
(wrong-shape inputs red on both checkers) ship with the API") requires to
be checker errors. This gate is the enforcement: it runs the corpus under
the pinned checkers (``pyright 1.1.414`` + ``ty 0.0.112`` — the typeprobe
dependency group) and fails unless every marker line

1. produces at least one error diagnostic from each checker whose
   rule-id matches the marker's declared set — ``MUST_ERROR(rule-a,
   rule-b): prose`` — (a marker that reds with the wrong rule — a stray
   missing-import satisfying a payload probe — is a red gate: the
   marker without its rule is the leak wearing a pass), and
2. carries the rule-id declaration at all — a bare ``MUST_ERROR`` is a
   gate failure (the assertion must name what it asserts),

and unless the checkers emit no error anywhere else in the corpus (the
unmarked-error rule): an error outside a marker is either a green-surface
regression (the corpus's clean lines — the two-faces boundary's honest
gap — must stay clean) or an unasserted red — both are gate failures.
(The old gate printed these as informational notes and passed — the
clean-site regression's escape hatch, removed.)

pyright runs under this directory's own ``pyrightconfig.json`` — the root
pyproject's ``tests`` executionEnvironment sets ``reportArgumentType =
false``, which would mute exactly the violations the probes assert (the
claim-door hole this config exists to fix).

The positive ``StepContext`` probe (``_positive_ctx_probe.py``) runs under
Pyright and must produce zero errors. The public-API consumer checks
(``public_api_consumer_types.py``) run under both Pyright and ``ty``: unmarked
consumer usage must be clean, while marked invalid usage must red on both.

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

#: The pinned checkers (the ``typeprobe`` dependency group; a checker
#: release moves the corpus's reds under the gate's feet — the pins are
#: the review).
PYRIGHT_VERSION = "1.1.414"
TY_VERSION = "0.0.112"

#: The probe corpus: one file per API surface (the claim door's engine corpus,
#: the typed API flow API's wiring corpus, the generic type-mechanism corpus,
#: the phase-2/-3/-4 attack rounds' surface corpora — the
#: negative probes ship with the API, build-protocol §7b). Each
#: MUST_ERROR marker reds on both checkers — with the rule-ids the
#: marker declares. Every corpus file is wired here: running the phase
#: probes only under their own invocations let three of seven rot off this
#: gate, their markers dead or wrong-rule as the signatures moved.
_CORPUS: tuple[str, ...] = (
    "attack_wf_negative_types.py",
    "wf_api_negative_types.py",
    "wf_generic_step_negative_types.py",
    "attack2_wf_phase2_types.py",
    "attack3_wf_negative_types.py",
    "attack4_new_surfaces_negative_types.py",
    # wire-or-delete, the gate's own law:
    # ``wf_gather_negative_types.py`` carried a live ``MUST_ERROR`` marker but
    # was registered nowhere — the gate never ran it, the marker was
    # decoration, the vacuous class the corpus walk rejects ("three
    # of seven corpus files unwired"). wired and re-derived against the current
    # signatures (the overload residual's door still reds on both checkers
    # with the declared rules).
    "wf_gather_negative_types.py",
    # a -> object decl is a static error at the decoration site, both checkers;
    # these hold that line in the corpus.
    "wf_workflow_decl_negative_types.py",
    # the expiry-as-value'S amendment — the expiry-as-value probes: the wait's timeout
    # face is the typed union (the decision models | Expired) and the
    # checker forces the fail-close arm (the bare unwrap + the
    # fall-through match red; the green door — both arms — stays clean).
    "wf_wait_expired_negative_types.py",
    # the Route literal's keys are checker-gated on both faces — a raw string
    # key (neither an enum member nor a payload type) reds; the type-keyed
    # green face stays clean.
    "wf_type_tagged_route_negative_types.py",
    # the route verb's arms are keyed by the union's member types — a raw
    # string key reds at the call site (the Route literal's discipline, at the
    # wiring verbs); the type-keyed green face (and the flat Promise[list[R]]
    # it returns) stays clean.
    "wf_graph_route_negative_types.py",
    # the child flows' probes (the child flows : the join's closed union
    # (``ChildOk[M] | ChildFailed | ChildCancelled | Expired``) forces
    # the fail-close arms — the bare unwrap reds the attribute, the
    # ChildOk-only match reds the fall-through against the body's
    # declared return; the all-arms green door stays clean.
    "wf_childflow_negative_types.py",
    # a list[Word] producer wired into a list[str] consumer reds at the wiring
    # site on both checkers (the single- promise list seam is typed — the
    # body's list[E] and the promise's list[E] must agree on E); the
    # matching-element green face stays clean.
    "wf_list_element_negative_types.py",
    # the execution policy's typed declarations: valid record/outcome/source
    # inference stays clean; the wrong-slot RetryPolicy and the unsupported
    # terminal-callback field red at the declaration site on both checkers.
    "wf_execution_policy_negative_types.py",
    # the transaction-joining emit and the all-emitted barrier: the connection
    # override, the barrier verb and the summary account are typed doors —
    # a wrapper/DSN connection, a cursor-less page, a non-promise source, a
    # non-string placement, a collection mode, and an incomplete summary
    # red on both checkers while the documented usage stays clean.
    "wf_emit_transaction_and_barrier_negative_types.py",
    # the batch result typing: ``EnqueueItem``'s covariant result parameter,
    # ``BatchHandle``'s invariant one, and ``SubJobEnqueuer.enqueue_batch``'s
    # ``BatchHandle[R]`` return are real (not Pydantic-erased) — the uniform and
    # mixed inference faces stay clean, a result outside the ``BaseModel | None``
    # bound, a handle used for another result model, and the sub-job batch's
    # ``failure_policy`` / ``finalizer`` doors red on both checkers.
    "batch_negative_types.py",
    # ``JobContext.for_each`` and ``ItemOutcomes[T]``: both None-returning and
    # value-returning async callables plus valid ``abort_on`` exception classes
    # stay clean while synchronous callables, invalid ``on_error`` literals,
    # invalid ``abort_on`` shapes, and generic item/outcome mismatches red on
    # both checkers.
    "context_for_each_negative_types.py",
    # the testing ``JobContext``'s production assignability: a testing context
    # fills a ``taskq.context.JobContext[P]`` parameter and a direct
    # ``ActorRef`` invocation cleanly, while a testing context for another
    # payload model reds the invariant generic on both checkers.
    "testing_job_context_negative_types.py",
    # the testing package's DI harness, actor seeder, and dispatch helpers: a
    # resolved provider keeps its registered type through ``get[T]``, both
    # actor-collection shapes are accepted, and ``RetryKind`` is the retry
    # vocabulary, while a mis-typed harness result, a bare actor-name string,
    # an unknown retry kind, and a wrong resolve target or passthrough shape
    # red on both checkers.
    "testing_utilities_negative_types.py",
    # Promoted public API exports (JobRow, retention_policy_floor,
    # clear_timescaledb_availability_cache, ExcInfoSafeBoundLogger,
    # events_level_filter, install_events_level_filter, safe_exception_parts,
    # configure_logging, worker_main/_async): consumer imports and valid calls
    # stay clean on both pyright and ty; the narrowed
    # ``settings.redis_protocol`` field assigns directly into the
    # ``make_redis_client_factory`` and ``TaskQ`` Redis doors and rejects an
    # arbitrary integer assignment on both checkers.
    "public_api_consumer_types.py",
    # ``JobsClient.enqueue`` and ``TaskQ.enqueue`` transactional ``connection=``
    # typing: valid ``asyncpg.Connection`` and ``None`` preserve ``JobHandle[R]``,
    # while wrong connection types and positional passing fail on both checkers.
    "enqueue_connection_negative_types.py",
    # ``ActorRef.with_options`` clones keep their payload/result
    # specialization: the green face types a clone and its enqueued
    # ``JobHandle[R]``, while a positional option, a wrongly typed option,
    # a wrong payload/result specialization, and a wrong enqueue payload red
    # on both checkers.
    "actor_with_options_negative_types.py",
    # ``TaskQClient`` is satisfied by both ``TaskQ`` and a test
    # ``JobsClient(InMemoryBackend(FakeClock(...)))`` with every grouped
    # return type intact; a shape missing an operation, a shape with an
    # incompatible operation signature, and the excluded lifecycle/backend
    # surfaces red on both checkers.
    "taskq_client_protocol_types.py",
    # the cron declaration and schedule client surfaces bind an ``ActorRef``
    # to its payload model: a matching model, a returned-model factory, a
    # legacy dict, and a payload-less schedule stay clean, while another
    # actor's model, a factory returning the wrong model, and a payload plus
    # a factory red on both checkers.
    "cron_schedule_client_types.py",
    # the workflow SYMBOL: every ``@app.workflow`` authoring form returns the
    # builder typed ``WorkflowSymbol[R]``, and ``app.get``/``app.has``/``run``/
    # ``FlowRunner``/``ctx.spawn_flow`` accept it (or the compiled graph) while
    # refusing a plain callable; the bare and empty-call forms keep the typed
    # builder door, and the spawn keeps ``result=`` mandatory and model-bounded.
    "wf_symbol_ergonomics_types.py",
    # the Backend/Clock ports' conformance faces: the production
    # ``PostgresBackend``/``SystemClock`` pair and the test-double
    # ``InMemoryBackend``/``FakeClock`` pair each fill a ``Backend``/``Clock``
    # parameter (the clock face through ``monotonic()``) — the root pyproject's
    # ``tests`` executionEnvironment sets ``reportArgumentType = false``, so
    # the unit suite's own call sites cannot hold this line.
    "backend_protocol_types.py",
)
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
