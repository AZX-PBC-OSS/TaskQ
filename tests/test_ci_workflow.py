"""Guards on how CI and the Makefile invoke uv.

The defect class these exist to prevent is invisible to every other check in the repo: the YAML
is valid, the commands succeed, and the suite goes green -- against a different set of packages
than the one the job installed.

A bare ``uv run`` re-resolves the interpreter and re-syncs on every invocation. That implicit
sync is inexact, so it will not uninstall an extra that is already present; but when it decides
the virtual environment it found is on the wrong interpreter, it REMOVES that environment and
rebuilds it from the DEFAULT dependency set. Every extra and every non-default group installed by
the preceding ``uv sync`` is gone. Measured on this project: 116 packages before, 111 after, and
``import fastapi`` failing in a leg that had asked for ``--extra fastapi``.

``--locked`` is the other half. Both ``--locked`` and ``--frozen`` refuse to re-resolve, so
neither can install a version ``uv.lock`` never described. They differ on what happens when
``pyproject.toml`` and ``uv.lock`` disagree: ``--frozen`` ignores the disagreement and produces a
green job silently missing a newly added dependency, while ``--locked`` asserts the lock is up to
date and fails. ``--frozen`` is therefore banned outright here, not merely discouraged.

The structural half of the fix is ``.github/actions/setup-uv-env``: one composite action owns
interpreter pinning and the single sync, so compliance is a property of the workflow's shape
rather than of every step carrying the right flags. The tests below check both -- that jobs go
through the action, and that nothing downstream re-syncs anyway.

Every exception is a named entry carrying its own justification, so the allowlist cannot widen
without someone writing down why.
"""

from __future__ import annotations

import ast
import json
import os
import re
import shlex
import subprocess
import sys
from pathlib import Path
from typing import Any, cast

import pytest
import yaml

_REPO_ROOT = Path(__file__).resolve().parents[1]
_WORKFLOW_DIR = _REPO_ROOT / ".github" / "workflows"
_ACTION_DIR = _REPO_ROOT / ".github" / "actions"
_SETUP_ACTION = "./.github/actions/setup-uv-env"

_WORKFLOWS = sorted(_WORKFLOW_DIR.glob("*.y*ml"))
_ACTIONS = sorted(_ACTION_DIR.glob("*/action.y*ml"))
# The repository's image definitions: the production worker image and the shipped
# example image. Their `RUN uv sync` lines build the venv an image ships, so they
# are held to the same lock discipline as a CI job - a `--frozen` sync there
# ships an image silently missing a dependency that pyproject gained.
_DOCKERFILES = sorted(
    {*(_REPO_ROOT).glob("Dockerfile*"), *(_REPO_ROOT / "examples").glob("Dockerfile*")}
)

# uv flags that consume the following token as their value. Needed to tell a flag's value apart
# from the command being run: in `uv run --python 3.12 pytest`, the flag list ends at `pytest`,
# not at `3.12`. Getting this wrong in the permissive direction lets a real bare `uv run`
# through; getting it wrong in the strict direction produces a false failure on a compliant
# command, which is how a guard like this loses its audience.
_VALUE_FLAGS = frozenset(
    {
        "--python",
        "--with",
        "--with-editable",
        "--with-requirements",
        "--group",
        "--extra",
        "--only-group",
        "--no-group",
        "--index",
        "--index-url",
        "--extra-index-url",
        "--directory",
        "--project",
        "--package",
        "--refresh-package",
        "--python-preference",
        "--color",
        "--cache-dir",
        "--config-file",
        "--config-setting",
    }
)


# --- workflow structure -----------------------------------------------------------------------
#
# yaml.safe_load returns Any. It is cast once, here, to a declared type rather than allowed to
# spread untyped through the module, so pyright strict has something to check the accessors
# against instead of silently accepting anything.

_YamlMap = dict[str, Any]


def _load_yaml(path: Path) -> _YamlMap:
    document = cast(object, yaml.safe_load(path.read_text(encoding="utf-8")))
    assert isinstance(document, dict), f"{path.name}: top level is not a mapping"
    return cast(_YamlMap, document)


def _on_triggers(path: Path) -> _YamlMap:
    """The workflow's `on:` block.

    PyYAML's safe_load reads the unquoted `on:` key as the boolean True (YAML
    1.1), not the string "on" -- ``dict[str, Any].get`` has no overload for a
    bool key, so the raw document is read as ``dict[object, Any]`` here
    rather than through ``_load_yaml``'s ``_YamlMap`` typing.
    """
    document = cast("dict[object, Any]", _load_yaml(path))
    triggers = cast(object, document.get(True) or {})
    assert isinstance(triggers, dict), f"{path.name}: `on` is not a mapping"
    return cast(_YamlMap, triggers)


def _jobs(path: Path) -> dict[str, _YamlMap]:
    jobs = cast(object, _load_yaml(path).get("jobs") or {})
    assert isinstance(jobs, dict), f"{path.name}: `jobs` is not a mapping"
    return cast("dict[str, _YamlMap]", jobs)


def _steps(job: _YamlMap) -> list[_YamlMap]:
    steps = cast(object, job.get("steps") or [])
    assert isinstance(steps, list), "`steps` is not a list"
    return [step for step in cast("list[object]", steps) if isinstance(step, dict)]


def _run_scripts(job: _YamlMap) -> str:
    return " ".join(str(step.get("run", "")) for step in _steps(job))


def _uv_invocations(text: str, subcommand: str) -> list[tuple[int, tuple[str, ...]]]:
    """(line number, flags) for every ``uv <subcommand>`` in *text*, comments stripped.

    Flags are the ``--`` tokens between the subcommand and the first positional argument, with
    the values of value-taking flags skipped. Returning the flags rather than the raw string is
    what makes ``uv run --python 3.12 --no-sync pytest`` compliant: a regex that stops at the
    first flag whose value is a separate token never sees the ``--no-sync`` that follows it.

    *text* must be shell, never raw YAML. Every one of these files documents its own uv rules in
    prose, and a scanner pointed at the raw file reports the explanation as a violation -- a `#`
    strip does not help, because YAML prose is a block scalar, not a comment. `_sources`
    is what extracts the shell.
    """
    found: list[tuple[int, tuple[str, ...]]] = []
    for number, raw in enumerate(text.splitlines(), start=1):
        code = raw.split("#", 1)[0]
        for match in re.finditer(rf"\buv\s+{subcommand}\b", code):
            rest = code[match.end() :]
            try:
                tokens = shlex.split(rest, comments=False)
            except ValueError:
                # Unbalanced quotes: the tail of a shell line we only half-see. Fall back to a
                # whitespace split rather than skipping the line, which would drop a real hit.
                tokens = rest.split()
            flags: list[str] = []
            index = 0
            while index < len(tokens):
                token = tokens[index]
                if not token.startswith("-"):
                    break
                flags.append(token.split("=", 1)[0])
                index += 2 if token in _VALUE_FLAGS else 1
            found.append((number, tuple(flags)))
    return found


def _makefile_text() -> str:
    """The Makefile with its uv-related variables expanded.

    ``$(UVRUN)`` and ``$(SYNC_ARGS)`` are the whole point of the Makefile's discipline, and a
    scanner that reads the file literally sees one guarded ``uv run`` at the definition and
    nothing at the call sites -- so every call site would go unchecked. Expanding the variables
    first means the recipes are audited as they actually run.
    """
    text = (_REPO_ROOT / "Makefile").read_text(encoding="utf-8")
    definitions: dict[str, str] = dict(
        re.findall(r"^(\w+)\s*:?=\s*(.+)$", text, flags=re.MULTILINE)
    )
    assert "UVRUN" in definitions, "Makefile no longer defines UVRUN; update this scanner"
    for name, value in definitions.items():
        text = text.replace(f"$({name})", value)
    return text


def _sources() -> list[tuple[str, str]]:
    """(location label, shell code) for every place in the repo that can invoke uv.

    Only real shell: a workflow's and a composite action's ``run:`` scripts, the image
    definitions' ``RUN`` lines, plus the expanded Makefile. Nothing else in a YAML file
    can execute a command, and everything else in these particular files is prose
    explaining the very rules being checked.
    """
    sources: list[tuple[str, str]] = []
    for path in _DOCKERFILES:
        sources.append((path.relative_to(_REPO_ROOT).as_posix(), path.read_text(encoding="utf-8")))
    for path in _WORKFLOWS:
        for job_name, job in _jobs(path).items():
            for step in _steps(job):
                script = str(step.get("run", ""))
                if script:
                    sources.append((f"{path.name}:{job_name}", script))
    for path in _ACTIONS:
        label = f"{path.parent.name}/{path.name}"
        runs = cast(_YamlMap, _load_yaml(path).get("runs") or {})
        steps = cast(object, runs.get("steps") or [])
        assert isinstance(steps, list), f"{label}: `runs.steps` is not a list"
        for step in cast("list[object]", steps):
            if isinstance(step, dict):
                script = str(cast(_YamlMap, step).get("run", ""))
                if script:
                    sources.append((label, script))
    sources.append(("Makefile", _makefile_text()))
    return sources


# --- exceptions -------------------------------------------------------------------------------
#
# Keyed by the exact flag tuple, so adding a flag to a command drops it out of the allowlist and
# back under the rule. Each entry states why the command is safe, not merely that it is allowed.

_UV_RUN_EXCEPTIONS: dict[tuple[str, ...], str] = {
    ("--no-project",): (
        "ci.yaml's `build` job inspects the built sdist/wheel with stdlib-only commands "
        "(`python -m tarfile`, `python -m zipfile`). That job deliberately syncs nothing, so "
        "there is no environment to preserve: `--no-sync` would have uv create an EMPTY .venv "
        "(it stops uv populating a missing environment, not creating one) and a bare `uv run` "
        "would build and populate a whole .venv just to reach the stdlib. `--no-project` uses no "
        "project environment at all, so nothing can be pruned or re-resolved."
    ),
}

_UV_SYNC_EXCEPTIONS: dict[tuple[str, ...], str] = {}


# --- scanner self-guards ----------------------------------------------------------------------


def test_the_scanner_finds_real_invocations() -> None:
    """Guards the guards. Every assertion below is satisfied by an empty scan, so a scanner that
    silently returned nothing would leave them all passing while checking nothing."""
    assert _WORKFLOWS, f"no workflows found under {_WORKFLOW_DIR}; has the directory moved?"
    assert _ACTIONS, f"no composite actions found under {_ACTION_DIR}"
    runs = [(name, hit) for name, text in _sources() for hit in _uv_invocations(text, "run")]
    syncs = [(name, hit) for name, text in _sources() for hit in _uv_invocations(text, "sync")]
    assert runs, "no `uv run` invocations found; the scanner is broken"
    assert syncs, "no `uv sync` invocations found; the scanner is broken"
    assert any(name == "Makefile" for name, _ in runs), (
        "no `uv run` seen in the Makefile; $(UVRUN) expansion has regressed and every call "
        "site is going unchecked"
    )
    assert any(name.startswith("ci.yaml:") for name, _ in runs), "no `uv run` seen in ci.yaml"
    assert any(name.startswith("setup-uv-env/") for name, _ in syncs), (
        "no `uv sync` seen in the shared setup action; the action scan has regressed"
    )
    assert any(name == "Dockerfile" for name, _ in syncs), (
        "no `uv sync` seen in the production Dockerfile; the image scan has regressed and "
        "its lock flags are unchecked"
    )
    assert any(name == "examples/Dockerfile" for name, _ in syncs), (
        "no `uv sync` seen in the shipped example Dockerfile; the image scan has regressed"
    )


def test_the_scanner_reads_flags_past_a_flag_that_takes_a_value() -> None:
    r"""Pins the exact parsing bug this scanner is written to avoid.

    Collecting flags with a naive ``(--\S+\s+)*`` regex stops at the first flag whose value is a
    separate token, so ``uv run --python 3.12 --no-sync pytest`` reports its flags as
    ``('--python',)`` and is condemned as a bare ``uv run``. A guard that fails on compliant
    commands gets entries added to its allowlist until it means nothing.
    """
    assert dict(_uv_invocations("uv run --python 3.12 --no-sync pytest -n 4", "run"))[1] == (
        "--python",
        "--no-sync",
    )
    assert dict(_uv_invocations("uv run --with pip-audit --no-sync pip-audit", "run"))[1] == (
        "--with",
        "--no-sync",
    )
    # `--flag=value` form, and a bare invocation, must both parse.
    assert dict(_uv_invocations("uv run --python=3.12 pytest", "run"))[1] == ("--python",)
    assert dict(_uv_invocations("uv run pytest", "run"))[1] == ()
    # A commented-out command is prose, not an invocation.
    assert _uv_invocations("# uv run pytest", "run") == []


# --- the rules --------------------------------------------------------------------------------


def test_every_uv_run_is_no_sync() -> None:
    """A bare ``uv run`` can discard the environment the preceding ``uv sync`` built.

    Every ``uv run`` in this repo sits downstream of an explicit sync that asked for extras and
    non-default groups, so an implicit sync can only ever narrow what that command was given --
    and when the interpreter disagrees it does not narrow the environment, it deletes it.
    """
    offenders: list[str] = []
    for name, text in _sources():
        for number, flags in _uv_invocations(text, "run"):
            if "--no-sync" in flags or flags in _UV_RUN_EXCEPTIONS:
                continue
            offenders.append(f"{name}:{number} (flags: {list(flags)})")
    assert not offenders, (
        "`uv run` without --no-sync re-resolves the interpreter and re-syncs, and can rebuild "
        "the environment from the default dependency set, dropping every extra and non-default "
        f"group: {offenders}. Add --no-sync, or add a justified entry to _UV_RUN_EXCEPTIONS."
    )


def test_every_uv_sync_is_locked() -> None:
    """``--locked`` fails the job when ``uv.lock`` no longer matches ``pyproject.toml``, rather
    than quietly re-resolving and installing a dependency set nobody reviewed."""
    offenders: list[str] = []
    for name, text in _sources():
        for number, flags in _uv_invocations(text, "sync"):
            if "--locked" in flags or "--check" in flags or flags in _UV_SYNC_EXCEPTIONS:
                continue
            offenders.append(f"{name}:{number} (flags: {list(flags)})")
    assert not offenders, (
        "`uv sync` without --locked may silently re-resolve and install a set that does not "
        f"match the committed lock: {offenders}"
    )


def test_frozen_is_never_used() -> None:
    """``--frozen`` and ``--locked`` both refuse to re-resolve, so the choice between them is
    only about what happens when ``pyproject.toml`` and ``uv.lock`` disagree. ``--frozen`` treats
    the lock as the source of truth and ignores the disagreement, so a dependency added without
    re-locking yields a green job silently missing it. ``--locked`` fails instead. Nothing in
    this repo wants the weaker one: both files are always present together, so the comparison is
    local and costs nothing.
    """
    offenders = [
        f"{name}:{number}"
        for name, text in _sources()
        for subcommand in ("run", "sync")
        for number, flags in _uv_invocations(text, subcommand)
        if "--frozen" in flags
    ]
    assert not offenders, (
        "use --locked, not --frozen: --frozen ignores a pyproject.toml/uv.lock disagreement and "
        f"ships an environment silently missing a newly added dependency: {offenders}"
    )


def test_uv_run_never_injects_an_undeclared_dependency() -> None:
    """``uv run --with X`` resolves X outside the lock, so the command runs against a package with
    no dependency review behind it and no other lane shares.

    This repo had ``uv run --with pip-audit pip-audit`` in the security job while ``pip-audit``
    was already declared in the ``dev`` group: the flag injected a second, separately resolved
    copy that shadowed the locked one, so the tool auditing the locked dependency set was itself
    not part of it. Anything needed at runtime belongs in a dependency group.
    """
    injecting = {"--with", "--with-requirements", "--with-editable"}
    offenders = [
        f"{name}:{number}"
        for name, text in _sources()
        for number, flags in _uv_invocations(text, "run")
        if injecting.intersection(flags)
    ]
    assert not offenders, (
        "`uv run --with` installs a dependency that uv.lock does not describe; declare it in a "
        f"[dependency-groups] entry instead: {offenders}"
    )


def test_every_job_that_uses_uv_goes_through_the_shared_setup_action() -> None:
    """The structural half of the fix, and the reason the rules above are hard to break.

    When each job installs uv, selects an interpreter and syncs for itself, compliance depends on
    every one of those steps carrying the right flags forever, and a new job copied from an old
    one inherits whatever the old one got wrong. Routing every job through one composite action
    means a job declares only which extras and groups it needs; the interpreter pin and the
    single ``--locked`` sync are not its business and cannot be omitted from it.
    """
    offenders: list[str] = []
    for path in _WORKFLOWS:
        for job_name, job in _jobs(path).items():
            scripts = _run_scripts(job)
            if "uv sync" not in scripts and "uv run" not in scripts:
                continue
            if any(step.get("uses") == _SETUP_ACTION for step in _steps(job)):
                continue
            offenders.append(f"{path.name}:{job_name}")
    assert not offenders, (
        f"these jobs invoke uv without going through `{_SETUP_ACTION}`, so their interpreter "
        f"pin and their sync flags are theirs to get right by hand: {offenders}"
    )


def test_no_job_installs_uv_or_selects_an_interpreter_behind_the_action_s_back() -> None:
    """A job that calls ``setup-uv`` or ``uv python install`` itself has reintroduced the
    per-job setup the shared action exists to remove, and its interpreter can then disagree with
    the one the action pinned."""
    offenders: list[str] = []
    for path in _WORKFLOWS:
        for job_name, job in _jobs(path).items():
            for step in _steps(job):
                if "astral-sh/setup-uv" in str(step.get("uses", "")):
                    offenders.append(f"{path.name}:{job_name} (installs uv directly)")
            if "uv python install" in _run_scripts(job):
                offenders.append(f"{path.name}:{job_name} (selects an interpreter directly)")
    assert not offenders, (
        f"uv setup belongs in `{_SETUP_ACTION}`, which every job already uses: {offenders}"
    )


def test_the_setup_action_pins_the_interpreter_for_the_whole_job() -> None:
    """``UV_PYTHON`` via ``$GITHUB_ENV``, not a per-command ``--python``.

    ``uv python install 3.12`` only downloads an interpreter; it does not select one. A later
    ``uv sync`` with no ``--python`` reads ``.python-version`` (3.13 here) and builds a 3.13
    environment under a step labelled "Set up Python 3.12" -- a job that advertises one
    interpreter and uses another is the defect.

    A per-command ``--python`` is not enough either: it decides one command's interpreter and
    leaves every other uv call in the job free to disagree, and a ``uv run`` that disagrees
    deletes the environment and rebuilds it from the default dependency set. ``UV_PYTHON`` is
    read by ``sync`` and ``run`` alike, and writing it to ``$GITHUB_ENV`` makes it outlive the
    composite action's own shells.
    """
    action = _ACTION_DIR / "setup-uv-env" / "action.yml"
    assert action.is_file(), f"{action} is missing; every workflow depends on it"
    text = action.read_text(encoding="utf-8")
    assert "UV_PYTHON=" in text and "GITHUB_ENV" in text, (
        "the shared action no longer exports UV_PYTHON to $GITHUB_ENV, so its interpreter pin "
        "dies with the action's own steps and the calling job's uv calls are free to re-resolve"
    )
    assert "uv sync --locked" in text, "the shared action's sync is no longer --locked"


def test_a_python_matrix_job_passes_the_matrix_value_to_the_setup_action() -> None:
    """The matrix legs are where a wrong interpreter is worst: every leg still passes, but they
    all ran the same version, so the matrix silently tested one interpreter instead of three.
    """
    offenders: list[str] = []
    for path in _WORKFLOWS:
        for job_name, job in _jobs(path).items():
            strategy = cast(_YamlMap, job.get("strategy") or {})
            matrix = cast(_YamlMap, strategy.get("matrix") or {})
            if not matrix.get("python-version"):
                continue
            passed = [
                cast(_YamlMap, step.get("with") or {}).get("python-version")
                for step in _steps(job)
                if step.get("uses") == _SETUP_ACTION
            ]
            if passed != ["${{ matrix.python-version }}"]:
                offenders.append(f"{path.name}:{job_name} (got {passed!r})")
    assert not offenders, (
        "a job with a `python-version` matrix must pass "
        f"`python-version: ${{{{ matrix.python-version }}}}` to `{_SETUP_ACTION}`, or every leg "
        f"runs the same default interpreter: {offenders}"
    )


def test_the_matrix_job_asserts_it_is_running_the_interpreter_it_advertises() -> None:
    """Belt and braces for the leg that cannot show this failure any other way.

    An interpreter mismatch stays silent for as long as the imports happen to resolve, which is
    the property that lets it survive review. An explicit version assertion in the job turns it
    into an immediate, named failure.
    """
    ci = next(wf for wf in _WORKFLOWS if wf.name == "ci.yaml")
    checked = False
    for job_name, job in _jobs(ci).items():
        strategy = cast(_YamlMap, job.get("strategy") or {})
        matrix = cast(_YamlMap, strategy.get("matrix") or {})
        if not matrix.get("python-version"):
            continue
        checked = True
        assert "sys.version_info" in _run_scripts(job), (
            f"ci.yaml:{job_name} fans out over interpreters but never checks which one it got"
        )
    assert checked, "ci.yaml no longer has a python-version matrix; this guard is now vacuous"


def test_a_postgres_version_matrix_job_feeds_the_matrix_into_the_test_harness() -> None:
    """A Postgres VERSION matrix is a false-green CI if the matrix value never
    reaches the containers the leg starts: every leg would pass while running
    the same default major, exactly the failure the matrix exists to prevent.
    The shared testcontainers harness reads ``TASKQ_TEST_PG_IMAGE`` at import
    (``taskq/testing/_shared_containers.py``), so every job fanning out over a
    ``postgres-version`` must pass ``postgres:${{ matrix.postgres-version }}``
    into that env key on every step that runs the suite."""
    offenders: list[str] = []
    for path in _WORKFLOWS:
        for job_name, job in _jobs(path).items():
            strategy = cast(_YamlMap, job.get("strategy") or {})
            matrix = cast(_YamlMap, strategy.get("matrix") or {})
            if not matrix.get("postgres-version"):
                continue
            ran_suite = False
            for step in _steps(job):
                env = cast(_YamlMap, step.get("env") or {})
                image = env.get("TASKQ_TEST_PG_IMAGE")
                if image is None:
                    continue
                ran_suite = True
                if image != "postgres:${{ matrix.postgres-version }}-alpine":
                    offenders.append(f"{path.name}:{job_name} (env got {image!r})")
            if not ran_suite:
                offenders.append(f"{path.name}:{job_name} (no step sets TASKQ_TEST_PG_IMAGE)")
    assert not offenders, (
        "a job with a `postgres-version` matrix must feed the matrix into "
        "`TASKQ_TEST_PG_IMAGE` (the shared-container harness's image seam), or every leg "
        f"tests the same default major: {offenders}"
    )


# --- the PostgreSQL support window's lanes ------------------------------------------------------
#
# The `cloud major - 1` support window is a CI property before it is a documented one: the majors
# the lanes run ARE the versions the project supports, and each seam is silent when it rots. A
# matrix leg that narrows leaves a documented major untested; a capability lane whose image drifts
# off the major it claims tests a different server under the right name; and the host-provisioned
# probes cluster falling back to Ubuntu's own `postgresql` package silently drops a major below the
# floor the probes assume.

_PG19_LANE = "pg19-capabilities"
_PG186_LANE = "pg18-6-regression"
_TIMESCALE_PREFIX = "timescale/timescaledb:"


def _ci_job(name: str) -> _YamlMap:
    ci = next(wf for wf in _WORKFLOWS if wf.name == "ci.yaml")
    jobs = _jobs(ci)
    assert name in jobs, f"ci.yaml no longer has a `{name}` job"
    return jobs[name]


def test_the_system_e2e_matrix_is_the_supported_postgres_window() -> None:
    """The system-e2e matrix is the version-support claim in executable form: readme/docs point a
    reader at it, and it is the tier that applies the full migration chain and drives real
    subprocess workers per major. A leg for a retired major claims support the bundled migrations
    no longer provide (they refuse below 18.6), and a missing 19 leg leaves the newest supported
    major unproven at the one tier that exercises the whole SQL lifecycle."""
    strategy = cast(_YamlMap, _ci_job("system-e2e").get("strategy") or {})
    matrix = cast(_YamlMap, strategy.get("matrix") or {})
    assert matrix.get("postgres-version") == ["18", "19"], (
        "the system-e2e matrix must be exactly the supported majors (18 and 19), or the "
        f"README/SUPPORT.md support window and the tested window disagree: {matrix!r}"
    )


@pytest.mark.parametrize(
    ("job_name", "image", "modules"),
    [
        pytest.param(
            _PG19_LANE,
            "postgres:19-alpine",
            (
                "tests/test_pg_capabilities.py",
                "tests/test_pg19_capabilities.py",
                "tests/test_wf_capability_exact_preflight.py",
                "tests/test_pg18_returning_old_new.py",
                "tests/test_pg18_uuidv7_and_max_uuid.py",
                "tests/test_pg18_storage_and_skip_scan.py",
                "tests/test_pg18_transaction_timeout.py",
                "tests/test_pg18_copy_ddl_recovery.py",
                "tests/test_enterprise_dsn_surfaces.py",
                "tests/test_pg_modernization_assembled.py",
                "tests/test_doctor_pg_engine.py",
                "tests/test_dispatch_statement_cache_pg.py",
                "tests/test_slot_pool.py",
                "tests/test_ratelimit_reservation_pg.py",
            ),
            id="pg19",
        ),
        pytest.param(
            _PG186_LANE,
            "postgres:18.6-alpine",
            (
                "tests/test_pg_capabilities.py",
                "tests/test_pg18_returning_old_new.py",
                "tests/test_pg18_uuidv7_and_max_uuid.py",
                "tests/test_pg18_storage_and_skip_scan.py",
                "tests/test_pg18_transaction_timeout.py",
                "tests/test_pg18_copy_ddl_recovery.py",
                "tests/test_wf_capability_exact_preflight.py",
                "tests/test_enterprise_dsn_surfaces.py",
                "tests/test_pg_modernization_assembled.py",
                "tests/test_doctor_pg_engine.py",
                "tests/test_dispatch_statement_cache_pg.py",
                "tests/test_slot_pool.py",
                "tests/test_ratelimit_reservation_pg.py",
            ),
            id="pg18.6",
        ),
    ],
)
def test_a_postgres_capability_lane_pins_its_image_and_runs_outside_system_e2e(
    job_name: str, image: str, modules: tuple[str, ...]
) -> None:
    """The two lanes the `system-e2e` matrix cannot serve.

    ``system-e2e`` selects only ``tests/system_e2e``, so widening its matrix to 19 never executes
    the capability modules: the PG 19 flags would be asserted nowhere but a version-override seam
    on a PG 18 container. Each lane therefore pins its own image through the shared harness seam
    and names its modules as explicit paths.
    """
    job = _ci_job(job_name)
    env = cast(_YamlMap, job.get("env") or {})
    assert env.get("TASKQ_TEST_PG_IMAGE") == image, (
        f"ci.yaml:{job_name} must pin TASKQ_TEST_PG_IMAGE to {image!r} (the shared-container "
        f"harness's image seam); it sets {env.get('TASKQ_TEST_PG_IMAGE')!r}"
    )
    assert job.get("timeout-minutes"), (
        f"ci.yaml:{job_name} declares no explicit timeout-minutes: an unbounded job hangs the "
        "required-checks set instead of failing it"
    )
    assert any("actions/setup-node" in str(step.get("uses", "")) for step in _steps(job)), (
        f"ci.yaml:{job_name} runs pytest without the repository's Node 22 setup; every new "
        "pytest lane must preserve the same runtime availability as the existing lanes"
    )
    scripts = _run_scripts(job)
    assert "tests/system_e2e" not in scripts, (
        f"ci.yaml:{job_name} selects tests/system_e2e, which is system-e2e's tier: it needs "
        "--system-e2e to import its app and would collect nothing here"
    )
    for module in modules:
        assert module in scripts, (
            f"ci.yaml:{job_name} no longer runs {module}, so the major it exists to verify "
            "goes unchecked"
        )


_PG19_REQUIRED_MODULES = (
    "tests/test_pg_capabilities.py",
    "tests/test_pg19_capabilities.py",
    "tests/test_wf_capability_exact_preflight.py",
    "tests/test_pg18_returning_old_new.py",
    "tests/test_pg18_uuidv7_and_max_uuid.py",
    "tests/test_pg18_storage_and_skip_scan.py",
    "tests/test_pg18_transaction_timeout.py",
    "tests/test_pg18_copy_ddl_recovery.py",
    "tests/test_enterprise_dsn_surfaces.py",
    "tests/test_pg_modernization_assembled.py",
    "tests/test_doctor_pg_engine.py",
    "tests/test_dispatch_statement_cache_pg.py",
    "tests/test_index_audit.py",
    "tests/test_slot_pool.py",
    "tests/test_ratelimit_reservation_pg.py",
)
_PG186_REQUIRED_MODULES = (
    "tests/test_pg_capabilities.py",
    "tests/test_pg18_returning_old_new.py",
    "tests/test_pg18_uuidv7_and_max_uuid.py",
    "tests/test_pg18_storage_and_skip_scan.py",
    "tests/test_pg18_transaction_timeout.py",
    "tests/test_pg18_copy_ddl_recovery.py",
    "tests/test_wf_capability_exact_preflight.py",
    "tests/test_enterprise_dsn_surfaces.py",
    "tests/test_pg_modernization_assembled.py",
    "tests/test_doctor_pg_engine.py",
    "tests/test_dispatch_statement_cache_pg.py",
    "tests/test_slot_pool.py",
    "tests/test_ratelimit_reservation_pg.py",
)
_TIMESCALE_REQUIRED_MODULES = (
    "tests/test_timescaledb_hypertables.py",
    "tests/test_timescale_retention_interplay.py",
    "tests/test_attack_rt_retention_integration.py",
    "tests/test_attempt_due_at.py",
    "tests/test_insights.py",
    "tests/test_archive_page_idx_migration_attacks.py",
)
_ADVERSARIAL_REQUIRED_MODULES = (
    "tests/probes_admin_actions_under_fire.py",
    "tests/probes_cli_races.py",
    "tests/probes_coverage_closers.py",
    "tests/probes_failed_parent_cascade.py",
    "tests/probes_fanin_and_pruner.py",
    "tests/probes_held_drive_livelock.py",
    "tests/probes_hold_identity.py",
    "tests/probes_loop_machinery.py",
    "tests/probes_nothing_stuck_shapes.py",
    "tests/probes_nothing_stuck_teeth.py",
    "tests/probes_teardown_endstate.py",
    "tests/probes_validator_rules.py",
)
_SCENARIO_REQUIRED_NODES = (
    "tests/test_scenario_grounds.py::test_s1_the_fan_out_with_the_approval_hold",
    "tests/test_scenario_grounds.py::test_s2_the_three_tenant_priority_split",
    "tests/test_scenario_grounds.py::test_s3_the_max_concurrent_damper",
    "tests/test_scenario_grounds.py::test_s4_the_reservation_guard",
    "tests/test_scenario_grounds.py::test_s5_retention_live",
    "tests/test_scenario_grounds.py::test_s6_the_retry_ladder",
    "tests/test_scenario_grounds.py::test_s7_the_degraded_faces",
)


@pytest.mark.parametrize(
    ("job_name", "step_name", "smallest_module", "expected_modules"),
    [
        pytest.param(
            _PG19_LANE,
            "Verify PostgreSQL 19 capabilities",
            "tests/test_dispatch_statement_cache_pg.py",
            _PG19_REQUIRED_MODULES,
            id="pg19",
        ),
        pytest.param(
            _PG186_LANE,
            "Verify the PostgreSQL 18.6 managed-cloud baseline",
            "tests/test_dispatch_statement_cache_pg.py",
            _PG186_REQUIRED_MODULES,
            id="pg18.6",
        ),
        pytest.param(
            "test-timescale",
            "Run the hypertable family",
            "tests/test_archive_page_idx_migration_attacks.py",
            _TIMESCALE_REQUIRED_MODULES,
            id="timescale",
        ),
    ],
)
def test_each_capability_lane_reds_when_any_one_module_stops_contributing(
    job_name: str,
    step_name: str,
    smallest_module: str,
    expected_modules: tuple[str, ...],
    tmp_path: Path,
) -> None:
    """Pytest's no-tests exit must belong to every required module, not their sum."""
    step = next(step for step in _steps(_ci_job(job_name)) if step.get("name") == step_name)
    script = str(step.get("run", ""))
    assert re.findall(r"tests/[A-Za-z0-9_]+\.py", script) == list(expected_modules)
    assert smallest_module in expected_modules
    log = tmp_path / f"{job_name}-uv-calls.txt"
    uv_double = """
uv() {
  printf '%s\\n' "$*" >> "${UV_CALL_LOG}"
  case "$*" in
    *"${UV_FAIL_ON}"*) return "${UV_FAIL_RC:-5}" ;;
  esac
  return 0
}
"""
    env = {
        **os.environ,
        "UV_CALL_LOG": str(log),
        "UV_FAIL_ON": "module-that-does-not-exist.py",
        "UV_FAIL_RC": "5",
    }
    proc = subprocess.run(  # noqa: S603  # Why: execute the checked-in lane shell against a fixed uv double.
        ["bash", "-c", uv_double + script],  # noqa: S607  # Why: the workflow runs this script with bash on PATH.
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
        env=env,
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    calls = log.read_text(encoding="utf-8").splitlines()
    assert len(calls) == len(expected_modules), calls
    assert [re.findall(r"tests/[A-Za-z0-9_]+\.py", call) for call in calls] == [
        [module] for module in expected_modules
    ]
    assert all("--fail-on-skip" in call for call in calls), (
        f"{job_name} must pass --fail-on-skip to every required module so an all-skipped "
        f"module fails closed instead of exiting 0: {calls}"
    )

    for fail_rc in ("5", "1"):
        env["UV_FAIL_ON"] = smallest_module
        env["UV_FAIL_RC"] = fail_rc
        proc = subprocess.run(  # noqa: S603  # Why: same fixed shell double, modelling no-tests (5) and fail-on-skip (1).
            ["bash", "-c", uv_double + script],  # noqa: S607  # Why: the workflow runs this script with bash on PATH.
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
            env=env,
        )
        assert proc.returncode != 0, proc.stdout + proc.stderr


@pytest.mark.parametrize(
    ("files", "extra_args", "expected_rc"),
    [
        pytest.param(
            {"test_ok.py": "def test_ok():\n    assert True\n"},
            ("--fail-on-skip",),
            0,
            id="pass",
        ),
        pytest.param(
            {
                "test_s.py": (
                    "import pytest\n@pytest.mark.skip(reason='gated')\ndef test_s():\n    pass\n"
                )
            },
            ("--fail-on-skip",),
            1,
            id="marked-skip-fails-closed",
        ),
        pytest.param(
            {
                "test_s.py": (
                    "import pytest\n@pytest.mark.skip(reason='gated')\ndef test_s():\n    pass\n"
                )
            },
            (),
            0,
            id="marked-skip-allowed-without-flag",
        ),
        pytest.param(
            {
                "test_rt.py": (
                    "import pytest\ndef test_runtime_skip():\n    pytest.skip('missing env')\n"
                )
            },
            ("--fail-on-skip",),
            1,
            id="runtime-skip-fails-closed",
        ),
        pytest.param(
            {
                "test_ok.py": "def test_ok():\n    assert True\n",
                "test_mod_skip.py": (
                    "import pytest\npytest.skip('missing dep', allow_module_level=True)\n"
                    "def test_never():\n    assert True\n"
                ),
            },
            ("--fail-on-skip",),
            1,
            id="module-level-skip-fails-closed",
        ),
        pytest.param(
            {
                "test_x.py": (
                    "import pytest\n"
                    "@pytest.mark.xfail(reason='known')\ndef test_x():\n    assert False\n"
                )
            },
            ("--fail-on-skip",),
            0,
            id="xfail-is-not-a-skip",
        ),
        pytest.param(
            {
                "test_ok.py": "def test_ok():\n    assert True\n",
                "test_s.py": (
                    "import pytest\n@pytest.mark.skip(reason='gated')\ndef test_s():\n    pass\n"
                ),
            },
            ("-n", "2", "--fail-on-skip"),
            1,
            id="xdist-worker-skip-fails-closed",
        ),
        pytest.param(
            {"test_ok.py": "def test_ok():\n    assert True\n"},
            ("-n", "2", "--fail-on-skip"),
            0,
            id="xdist-pass-remains-green",
        ),
        pytest.param(
            {
                "test_ok.py": "def test_ok():\n    assert True\n",
                "test_mod_skip.py": (
                    "import pytest\npytest.skip('missing dep', allow_module_level=True)\n"
                    "def test_never():\n    assert True\n"
                ),
            },
            ("-n", "2", "--fail-on-skip"),
            1,
            id="xdist-module-skip-fails-closed",
        ),
    ],
)
def test_fail_on_skip_plugin_refuses_skipped_tests_and_modules(
    files: dict[str, str],
    extra_args: tuple[str, ...],
    expected_rc: int,
    tmp_path: Path,
) -> None:
    """The root conftest --fail-on-skip flag fails closed on any skip without log parsing."""
    paths: list[str] = []
    for name, source in files.items():
        test_file = tmp_path / name
        test_file.write_text(source, encoding="utf-8")
        paths.append(str(test_file))
    env = {**os.environ, "PYTHONPATH": str(_REPO_ROOT)}
    proc = subprocess.run(  # noqa: S603  # Why: run pytest with the repo's root conftest plugin against temp test files.
        [
            sys.executable,
            "-m",
            "pytest",
            "-p",
            "conftest",
            "--no-header",
            "-q",
            *extra_args,
            *paths,
        ],
        cwd=str(tmp_path),
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert proc.returncode == expected_rc, proc.stdout + proc.stderr


def test_adversarial_probes_panel_benchmark_and_scenario_grounds_fail_closed(
    tmp_path: Path,
) -> None:
    """Adversarial probes, panel latency benchmark, and scenario grounds cannot lose
    coverage silently via a shrinking wildcard glob or skipped tests."""
    # 1. Adversarial probes: explicit module list matching every tests/probes_*.py file,
    #    per-module --fail-on-skip invocation, and clean pg_ctl stop even on failure.
    probe_step = next(
        step for step in _steps(_ci_job("test")) if "ATTACK4_PG_DATA" in str(step.get("run", ""))
    )
    probe_script = str(probe_step.get("run", ""))
    assert "tests/probes_*.py" not in probe_script, (
        "Run the adversarial probes must enumerate probe modules explicitly instead of "
        "using a wildcard glob that can silently shrink"
    )
    expected_probes = list(_ADVERSARIAL_REQUIRED_MODULES)
    disk_probes = sorted(
        f"tests/{path.name}" for path in (_REPO_ROOT / "tests").glob("probes_*.py")
    )
    assert disk_probes == expected_probes, (
        f"adversarial probe corpus drifted from the required manifest: "
        f"disk={disk_probes} required={expected_probes}"
    )
    listed_probes = re.findall(r"tests/probes_[A-Za-z0-9_]+\.py", probe_script)
    assert listed_probes == expected_probes, (
        f"adversarial probe list drifted from the required manifest: "
        f"ci={listed_probes} required={expected_probes}"
    )

    # Run only the loop + teardown tail of the probe script against bash doubles.
    loop_start = probe_script.index("modules=(")
    loop_script = "pgroot=/tmp/fake-pg\n" + probe_script[loop_start:]
    empty_loop_script = re.sub(
        r"modules=\(\n(?:.*\n)*?\)",
        "modules=()",
        loop_script,
        count=1,
    )
    assert empty_loop_script != loop_script
    uv_log = tmp_path / "probes-uv.txt"
    pg_log = tmp_path / "probes-pg.txt"
    doubles = """
uv() {
  printf '%s\\n' "$*" >> "${UV_CALL_LOG}"
  case "$*" in
    *"${UV_FAIL_ON}"*) return "${UV_FAIL_RC:-1}" ;;
  esac
  return 0
}
pg_ctl() {
  printf '%s\\n' "$*" >> "${PG_CALL_LOG}"
  return 0
}
"""
    env = {
        **os.environ,
        "UV_CALL_LOG": str(uv_log),
        "PG_CALL_LOG": str(pg_log),
        "UV_FAIL_ON": "no-such-probe.py",
        "UV_FAIL_RC": "1",
    }
    ok_proc = subprocess.run(  # noqa: S603  # Why: fixed shell doubles over the checked-in loop.
        ["bash", "-c", "set -euo pipefail\n" + doubles + loop_script],  # noqa: S607
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
        env=env,
    )
    assert ok_proc.returncode == 0, ok_proc.stdout + ok_proc.stderr
    probe_calls = uv_log.read_text(encoding="utf-8").splitlines()
    assert len(probe_calls) == len(expected_probes), probe_calls
    assert all("--fail-on-skip" in call for call in probe_calls), probe_calls
    assert all("not load_sensitive" in call for call in probe_calls), probe_calls
    assert "stop -m fast" in pg_log.read_text(encoding="utf-8")

    pg_log.unlink()
    empty_proc = subprocess.run(  # noqa: S603  # Why: prove an emptied evidence list cannot exit green.
        ["bash", "-c", "set -euo pipefail\n" + doubles + empty_loop_script],  # noqa: S607
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
        env=env,
    )
    assert empty_proc.returncode != 0, empty_proc.stdout + empty_proc.stderr
    assert "stop -m fast" in pg_log.read_text(encoding="utf-8")

    for fail_rc in ("1", "5"):
        pg_log.unlink()
        env["UV_FAIL_ON"] = expected_probes[-1]
        env["UV_FAIL_RC"] = fail_rc
        fail_proc = subprocess.run(  # noqa: S603  # Why: verify non-zero exit + pg_ctl teardown.
            ["bash", "-c", "set -euo pipefail\n" + doubles + loop_script],  # noqa: S607
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
            env=env,
        )
        assert fail_proc.returncode == int(fail_rc), fail_proc.stdout + fail_proc.stderr
        assert "stop -m fast" in pg_log.read_text(encoding="utf-8")

    # 2. Panel latency benchmark: exact node ID with --system-e2e and --fail-on-skip.
    panel_step = next(
        step
        for step in _steps(_ci_job("load-sensitive"))
        if step.get("name") == "Run the panel latency benchmark"
    )
    panel_run = str(panel_step.get("run", ""))
    assert (
        "tests/probes_admin_actions_under_fire.py::"
        "test_the_panel_and_page_latency_on_a_200_child_map"
    ) in panel_run
    assert "--system-e2e" in panel_run
    assert "--fail-on-skip" in panel_run

    # 3. Scenario grounds: every test_* node in tests/test_scenario_grounds.py is
    #    named explicitly and run with --fail-on-skip and TASKQ_SCENARIO_GROUNDS=1.
    scenario_job = _ci_job("scenario-grounds")
    scenario_env = cast(_YamlMap, scenario_job.get("env") or {})
    assert scenario_env.get("TASKQ_SCENARIO_GROUNDS") == "1"
    scenario_step = next(
        step for step in _steps(scenario_job) if step.get("name") == "Run the scenario grounds"
    )
    scenario_run = str(scenario_step.get("run", ""))
    scenario_ast = ast.parse(
        (_REPO_ROOT / "tests" / "test_scenario_grounds.py").read_text(encoding="utf-8")
    )
    disk_nodes = [
        f"tests/test_scenario_grounds.py::{node.name}"
        for node in scenario_ast.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name.startswith("test_")
    ]
    expected_nodes = list(_SCENARIO_REQUIRED_NODES)
    assert disk_nodes == expected_nodes, (
        f"scenario-grounds corpus drifted from the required manifest: "
        f"disk={disk_nodes} required={expected_nodes}"
    )
    listed_nodes = re.findall(r"tests/test_scenario_grounds\.py::test_[A-Za-z0-9_]+", scenario_run)
    assert listed_nodes == expected_nodes, (
        f"scenario-grounds node list drifted from the required manifest: "
        f"ci={listed_nodes} required={expected_nodes}"
    )
    assert "--fail-on-skip" in scenario_run


def test_the_full_suite_runs_enterprise_tls_on_the_floating_pg18() -> None:
    """The third TLS version is the floating 18 line, not another 18.6 run.

    The enterprise module defaults its dedicated containers to 18.6 when the
    variable is absent. The full suite is where integration tests run on the
    floating 18 image, so its step must make that image explicit; otherwise
    18.6 and 19 are covered in their capability lanes but 18.7+ TLS is never
    exercised anywhere in CI.
    """
    step = next(
        step
        for step in _steps(_ci_job("test"))
        if str(step.get("name", "")).startswith("Run the suite")
    )
    env = cast(_YamlMap, step.get("env") or {})
    assert env.get("TASKQ_TEST_PG_IMAGE") == "postgres:18-alpine", env


def test_the_timescaledb_lane_image_matches_the_suite_default() -> None:
    """An operative TimescaleDB pin must mean one thing. The CI lane's
    ``TASKQ_TEST_TIMESCALEDB_IMAGE`` and the modules' own defaults are the same tag by
    construction; a lane pinned ahead of (or behind) the default makes CI prove a different server
    than a developer runs, and the docs then point at whichever one someone last read.

    ``benchmarks/`` is deliberately outside this law: its image is the provenance of committed
    result artifacts, so it moves only with a re-measurement."""
    job = _ci_job("test-timescale")
    declared: list[object] = [
        cast(_YamlMap, job.get("env") or {}).get("TASKQ_TEST_TIMESCALEDB_IMAGE")
    ]
    declared += [
        cast(_YamlMap, step.get("env") or {}).get("TASKQ_TEST_TIMESCALEDB_IMAGE")
        for step in _steps(job)
    ]
    lane_images = {value for value in declared if value is not None}
    assert len(lane_images) == 1, (
        "the test-timescale lane must pin exactly one TimescaleDB image: "
        f"{sorted(map(str, lane_images))}"
    )
    lane_image = lane_images.pop()
    assert isinstance(lane_image, str) and lane_image.startswith(_TIMESCALE_PREFIX), (
        f"the test-timescale lane no longer pins a TimescaleDB image: {lane_image!r}"
    )
    offenders: list[str] = []
    for path in sorted((_REPO_ROOT / "tests").rglob("*.py")):
        text = path.read_text(encoding="utf-8")
        for tag in re.findall(_TIMESCALE_PREFIX + r"[\w.\-]+", text):
            if tag != lane_image:
                offenders.append(f"{path.relative_to(_REPO_ROOT).as_posix()}: {tag}")
    assert not offenders, (
        f"these test modules default to a TimescaleDB image other than the lane's {lane_image!r}:"
        "\n" + "\n".join(offenders)
    )


def test_the_docs_job_executes_the_migrating_graph_guide_harness() -> None:
    """The standalone harness is the regression gate for its documented flow calls.

    It is not a pytest module and the fence runner does not import it, so an explicit CI call is
    the only thing that can red when its ``create_flow`` / ``RunClaim`` usage or PostgreSQL image
    drifts away from the built API it claims to verify.
    """
    scripts = _run_scripts(_ci_job("docs-examples"))
    assert "uv run --no-sync python docs/guides/verify_guide.py" in scripts, (
        "docs-examples no longer executes docs/guides/verify_guide.py; its 11 verdicts are the "
        "only end-to-end regression coverage for the migrating-graph guide's own harness"
    )


def test_the_adversarial_probes_install_postgresql_18_from_pgdg() -> None:
    """The probes provision their own cluster on the runner host. Ubuntu's own ``postgresql``
    package is an older major, so installing it by name silently runs the probes against a server
    below the product's floor: the probe outcomes would be judged on a version the migrations
    refuse. The install is pinned to the PGDG repository's 18 and the binary path is asserted."""
    probe_steps = [
        str(step.get("run", ""))
        for step in _steps(_ci_job("test"))
        if "ATTACK4_PG_DATA" in str(step.get("run", ""))
    ]
    assert probe_steps, "the adversarial-probes step is gone from the test job"
    script = "\n".join(probe_steps)
    assert "apt.postgresql.org" in script, (
        "the adversarial-probes step no longer adds the PGDG repository, so it provisions "
        "whatever PostgreSQL Ubuntu ships rather than the product's baseline"
    )
    assert "postgresql-18" in script, (
        "the adversarial-probes step no longer installs postgresql-18 by name"
    )
    assert "/usr/lib/postgresql/18/bin" in script, (
        "the adversarial-probes step no longer selects the 18 binary directory, so a host that "
        "already has another major on PATH wins"
    )
    assert re.search(r"apt-get install[^\n]*\bpostgresql\s*(?:$|\n)", script) is None, (
        "the adversarial-probes step installs Ubuntu's bare `postgresql` package again"
    )
    # The install is on the critical path of a required check, against an external
    # repository, and it decides which key the runner trusts for root-installed
    # packages: bounded retries for the transient failures, and the key's own
    # fingerprint for the one failure a retry must not paper over.
    assert "--retry 3" in script and "--max-time 30" in script, (
        "the PGDG key download must bound its retries and total time: an apt mirror "
        "that stalls must fail this check quickly instead of holding the lane open"
    )
    assert "Acquire::Retries=3" in script, (
        "apt-get update/install must retry a transient repository failure instead of "
        "reding a required lane with nothing behind it"
    )
    assert "B97B0AFCAA1A47F044F244A07FCC7D46ACCC4CF8" in script, (
        "the downloaded PGDG key is installed without checking its fingerprint, so an "
        "intercepted download becomes a trusted root-repository key"
    )
    assert "gpg --show-keys" in script, (
        "the key fingerprint check must read the downloaded key file itself"
    )


@pytest.mark.parametrize(
    ("mode", "accepted"),
    [
        pytest.param("expected", True, id="expected-key"),
        pytest.param("wrong", False, id="wrong-key"),
        pytest.param("extra", False, id="additional-key-is-not-trusted"),
    ],
)
def test_the_pgdg_key_check_covers_the_whole_downloaded_keyring(
    mode: str, accepted: bool, tmp_path: Path
) -> None:
    """A valid first key must not whitewash a second key apt would also trust.

    The workflow installs the whole file as apt's signed-by keyring. Checking
    only the first fingerprint lets a valid PGDG key plus an attacker's key
    through, making the later package signature check meaningless for that
    second key. Execute the checked-in comparison against all three shapes.
    """
    import textwrap

    probe_steps = [
        str(step.get("run", ""))
        for step in _steps(_ci_job("test"))
        if "ATTACK4_PG_DATA" in str(step.get("run", ""))
    ]
    script = "\n".join(probe_steps)
    match = re.search(
        r"^\s*pgdg_key_fingerprint=.*?^\s*if \[ .*?^\s*fi$",
        script,
        flags=re.MULTILINE | re.DOTALL,
    )
    assert match is not None, "the PGDG fingerprint-verification block is gone"
    verification = textwrap.dedent(match.group(0))
    expected = "B97B0AFCAA1A47F044F244A07FCC7D46ACCC4CF8"
    wrong = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
    fake_gpg = f"""
gpg() {{
  case "${{KEY_MODE}}" in
    expected) printf 'fpr:::::::::%s:\\n' '{expected}' ;;
    wrong) printf 'fpr:::::::::%s:\\n' '{wrong}' ;;
    extra) printf 'fpr:::::::::%s:\\nfpr:::::::::%s:\\n' '{expected}' '{wrong}' ;;
  esac
}}
"""
    proc = subprocess.run(  # noqa: S603  # Why: execute the checked-in key comparison with a fixed gpg double.
        ["bash", "-c", "set -euo pipefail\n" + fake_gpg + verification],  # noqa: S607  # Why: CI and the test host resolve bash on PATH.
        cwd=tmp_path,
        env={**os.environ, "KEY_MODE": mode},
        capture_output=True,
        text=True,
        check=False,
    )

    assert (proc.returncode == 0) is accepted, (
        f"the {mode} keyring was {'accepted' if proc.returncode == 0 else 'refused'}: "
        f"{proc.stdout}{proc.stderr}"
    )


# --- publish attestations gating ---------------------------------------------------------------
#
# `github.event_name` inside a called reusable workflow reflects the caller's triggering event,
# not the literal string `workflow_call` -- release-please.yml triggers on `push`, so a guard
# written as `github.event_name != 'workflow_call'` is always true there too, and would silently
# re-enable attestations on the one path that must not have them. The fix is an explicit input
# the caller sets, which these tests pin structurally.


def test_publish_declares_an_attestations_workflow_call_input_defaulting_on() -> None:
    """Direct triggers (tag push, workflow_dispatch) get attestations unless a caller opts out."""
    publish = next(wf for wf in _WORKFLOWS if wf.name == "publish.yml")
    triggers = _on_triggers(publish)
    workflow_call = cast(_YamlMap, triggers.get("workflow_call", {}))
    inputs = cast(_YamlMap, workflow_call.get("inputs", {}))
    attestations = cast(_YamlMap, inputs.get("attestations") or {})
    assert attestations, "publish.yml's workflow_call no longer declares an `attestations` input"
    assert attestations.get("type") == "boolean"
    assert attestations.get("default") is True


def test_publish_step_gates_on_the_attestations_input_not_the_caller_s_event_name() -> None:
    """Pins the actual bug: the publish step must read `inputs.attestations`, never
    `github.event_name`, which cannot distinguish a `workflow_call` invocation from the caller's
    own trigger."""
    publish = next(wf for wf in _WORKFLOWS if wf.name == "publish.yml")
    jobs = _jobs(publish)
    publish_job = jobs["publish"]
    step = next(
        step
        for step in _steps(publish_job)
        if "pypi-publish" in str(step.get("uses", ""))
        or "gh-action-pypi-publish" in str(step.get("uses", ""))
    )
    assert re.search(r"@[0-9a-f]{40}$", str(step.get("uses", ""))), (
        "the PyPI publisher runs with id-token: write; a mutable action ref can "
        "replace the code that publishes the release"
    )
    expression = str(cast(_YamlMap, step.get("with") or {}).get("attestations", ""))
    assert "inputs.attestations" in expression, (
        f"publish step's attestations gate is {expression!r}; it must read the `attestations` "
        "workflow_call input, not github.event_name (which reflects the caller's trigger, not "
        "whether this run is a workflow_call)"
    )
    assert "event_name" not in expression, (
        f"publish step's attestations gate is {expression!r}; github.event_name is always the "
        "CALLER's trigger inside a reusable workflow and cannot detect workflow_call"
    )


def test_release_please_disables_attestations_on_its_publish_call() -> None:
    """The one path where attestations must be off: PyPI rejects a Sigstore certificate whose
    Build Config URI records release-please.yml instead of the top-level publish.yml."""
    release_please = next(wf for wf in _WORKFLOWS if wf.name == "release-please.yml")
    jobs = _jobs(release_please)
    publish_job = next(job for name, job in jobs.items() if name == "publish")
    assert publish_job.get("uses") == "./.github/workflows/publish.yml"
    passed = cast(_YamlMap, publish_job.get("with") or {})
    assert passed.get("attestations") is False, (
        f"release-please.yml's call to publish.yml passes attestations={passed.get('attestations')!r}; "
        "it must explicitly pass false, since publish.yml cannot detect this case itself"
    )


def test_every_documented_exception_is_still_in_use() -> None:
    """An allowlist entry whose command has been fixed or deleted is a hole waiting for the next
    command that happens to share its flags. Removing dead entries keeps the list honest."""
    live_run = {flags for _, text in _sources() for _, flags in _uv_invocations(text, "run")}
    live_sync = {flags for _, text in _sources() for _, flags in _uv_invocations(text, "sync")}
    stale = [str(key) for key in _UV_RUN_EXCEPTIONS if key not in live_run]
    stale += [str(key) for key in _UV_SYNC_EXCEPTIONS if key not in live_sync]
    assert not stale, f"unused entries in the uv allowlist; delete them: {stale}"


def test_every_job_that_runs_the_admin_js_tests_installs_node() -> None:
    """The admin.js tests skip without Node on a developer machine and fail under
    ``CI=true``; a job that runs the web_admin tests without a setup-node step would
    therefore fail outright, and one that ran them before that guard existed was
    silently skipping them. Every job whose pytest invocation can reach
    tests/web_admin must install Node first."""
    offenders: list[str] = []
    for path in _WORKFLOWS:
        for job_name, job in _jobs(path).items():
            step_scripts = [str(step.get("run", "")) for step in _steps(job)]
            pytest_scripts = [s for s in step_scripts if "pytest" in s]
            if not pytest_scripts or all(
                "tests/e2e" in s or '-m "slow' in s for s in pytest_scripts
            ):
                continue

            def _can_reach_web_admin(script: str) -> bool:
                """A pytest invocation can collect tests/web_admin when
                it binds no explicit paths (the whole-suite invocation)
                or binds a path that is (or covers) web_admin."""
                paths = re.findall(r"tests/[A-Za-z0-9_./-]+", script)
                return not paths or any("web_admin" in p for p in paths)

            # The node demand is per invocation: a job skips node only
            # when every pytest invocation is path-bound away from
            # tests/web_admin (the docs-examples job's shape) — one
            # whole-suite invocation in the job demands node for the
            # job.
            if all(not _can_reach_web_admin(s) for s in pytest_scripts):
                continue
            if not any("actions/setup-node" in str(step.get("uses", "")) for step in _steps(job)):
                offenders.append(f"{path.name}:{job_name}")
    assert not offenders, (
        f"these jobs run the fast test suite without installing Node, so the admin.js "
        f"tests would fail under CI=true: {offenders}"
    )


def test_every_extra_with_tagged_tests_has_a_test_extras_leg() -> None:
    """The extra-gated families each get their own ``test-extras`` leg, and the
    leg selects by marker — so an extra whose marker is used by no test, or a
    marker whose extra has no leg, is a silent coverage hole wearing a green
    checkmark: ``pytest -m "<marker>"`` deselects everything and the job still
    passes (the [prometheus] incident — the extra shipped seven test modules
    and CI had no leg that ran them, because the modules rode the ``otel``
    marker and the otel leg's sync installs no prometheus exporter). Both
    halves are pinned: an extra with tagged tests must have a leg whose sync
    installs that extra, and a leg must not select a marker no test uses."""
    import tomllib

    pyproject = tomllib.loads((_REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    extras = set(pyproject["project"]["optional-dependencies"])

    tagged: dict[str, list[str]] = {}
    for path in sorted((_REPO_ROOT / "tests").rglob("test_*.py")):
        text = path.read_text(encoding="utf-8")
        for extra in extras:
            if f"pytest.mark.{extra}" in text:
                tagged.setdefault(extra, []).append(path.relative_to(_REPO_ROOT).as_posix())

    ci = next(wf for wf in _WORKFLOWS if wf.name == "ci.yaml")
    test_extras = next((job for name, job in _jobs(ci).items() if name == "test-extras"), None)
    assert test_extras is not None, "ci.yaml no longer has a test-extras job; this pin is vacuous"
    strategy = cast(_YamlMap, test_extras.get("strategy") or {})
    matrix = cast(_YamlMap, strategy.get("matrix") or {})
    include = cast("list[_YamlMap]", matrix.get("include") or [])
    legs = {
        str(leg.get("extra")): str(leg.get("sync") or "") for leg in include if leg.get("extra")
    }

    missing = sorted(set(tagged) - set(legs))
    assert not missing, (
        f"extras {missing} have tests tagged pytest.mark.<extra> but no test-extras leg "
        f"selects them (`pytest -m <extra>` deselects everything and passes): the tagged "
        f"files are {tagged}. Add a matrix include for each, with a sync that installs the extra."
    )
    uninstalled = {extra: legs[extra] for extra in tagged if f"--extra {extra}" not in legs[extra]}
    assert not uninstalled, (
        f"test-extras legs whose sync does not install their own extra: {uninstalled}"
    )
    legless = sorted(set(legs) - set(tagged))
    assert not legless, (
        f"test-extras legs {legless} select a marker no test file uses — the leg is a "
        "fake gate (0 tests, green). Tag the extra's real tests with its marker, or delete the leg."
    )


def test_the_private_broker_pause_module_is_serial_only() -> None:
    """The SSE conservation module pauses a PRIVATE Dragonfly against a 1.0 s
    heartbeat / 1.5 s broker read deadline (0.5 s scheduling grace). Under a
    parallel xdist lane, event-loop jitter trips ``sse-redis-read-timeout``
    on the server's ``cancel_on_finish`` task independently of conservation
    behaviour. The guard is lane placement: the module must
    carry ``load_sensitive`` so the root/parallel lanes deselect it, and the
    ``load-sensitive`` job must select it serially. Losing either half
    silently puts a wall-clock-fragile module back in a parallel lane."""
    module = _REPO_ROOT / "tests/web_progress/test_attack478_conserve.py"
    tree = ast.parse(module.read_text(encoding="utf-8"))

    def _is_load_sensitive(node: ast.AST) -> bool:
        return (
            isinstance(node, ast.Attribute)
            and node.attr == "load_sensitive"
            and isinstance(node.value, ast.Attribute)
            and node.value.attr == "mark"
            and isinstance(node.value.value, ast.Name)
            and node.value.value.id == "pytest"
        )

    marker_lists = [
        node.value
        for node in tree.body
        if isinstance(node, ast.Assign)
        and any(
            isinstance(target, ast.Name) and target.id == "pytestmark" for target in node.targets
        )
    ]
    assert any(
        isinstance(value, (ast.List, ast.Tuple))
        and any(_is_load_sensitive(elt) for elt in value.elts)
        for value in marker_lists
    ), (
        f"{module.relative_to(_REPO_ROOT)} no longer declares pytest.mark.load_sensitive in "
        "its pytestmark; it would be collected by the parallel root lane, where its "
        "private-broker pause races the SSE read deadline"
    )

    ci = next(wf for wf in _WORKFLOWS if wf.name == "ci.yaml")
    jobs = _jobs(ci)
    test_job = jobs.get("test")
    assert test_job is not None, "ci.yaml no longer has the root `test` job"
    whole_suite_runs = [
        str(step.get("run", ""))
        for step in _steps(test_job)
        if "pytest" in str(step.get("run", "")) and "tests/probes_" not in str(step.get("run", ""))
    ]
    assert whole_suite_runs, "the root `test` job no longer runs a whole-suite pytest step"
    assert all("not load_sensitive" in run for run in whole_suite_runs), (
        "the root `test` job's whole-suite selection no longer excludes load_sensitive; "
        f"the module rides the parallel lane again (runs: {whole_suite_runs})"
    )

    load_job = jobs.get("load-sensitive")
    assert load_job is not None, "ci.yaml no longer has the `load-sensitive` job"
    load_runs = [
        str(step.get("run", ""))
        for step in _steps(load_job)
        if "load_sensitive" in str(step.get("run", ""))
    ]
    assert any('-m "load_sensitive and not timescale"' in run for run in load_runs), (
        "the load-sensitive job no longer selects `load_sensitive and not timescale`; "
        f"the module would not run in the serial lane (runs: {load_runs})"
    )
    assert all(" -n " not in run and "--dist" not in run for run in load_runs), (
        "the load-sensitive job's marker selection is no longer serial; the module's "
        "lane premise is a single worker"
    )


def test_every_sharded_pytest_branch_populates_its_shard_file_list() -> None:
    """Every sharded CI job that passes ``"${files[@]}"`` to pytest must
    populate ``files`` from ``scripts/ci_shard.py`` on EVERY control-flow
    branch that executes pytest.

    Putting ``mapfile -t files < <(... scripts/ci_shard.py ...)`` inside the
    ``if`` branch of an ``if ... else ... fi`` while passing ``"${files[@]}"``
    in the ``else`` branch silently expands to zero arguments under bash 5
    even with ``set -u``, causing every smoke shard to run the entire
    non-integration suite instead of its assigned shard."""
    ci = next(wf for wf in _WORKFLOWS if wf.name == "ci.yaml")
    checked_invocations = 0
    offenders: list[str] = []

    for job_name, job in _jobs(ci).items():
        strategy = cast(_YamlMap, job.get("strategy") or {})
        matrix = cast(_YamlMap, strategy.get("matrix") or {})
        if not matrix.get("shard"):
            continue
        for step in _steps(job):
            script = str(step.get("run", ""))
            if "ci_shard.py" not in script and "${files[@]}" not in script:
                continue
            step_name = str(step.get("name", "<unnamed>"))
            # Track whether `files` was populated unconditionally at top level
            # versus only inside a conditional branch (`if`/`elif`/`else`).
            in_conditional = False
            top_level_populated = False
            branch_populated = False
            branch_label = "top-level"
            for lineno, raw in enumerate(script.splitlines(), start=1):
                code = raw.split("#", 1)[0].strip()
                if not code:
                    continue
                if re.match(r"^if\b", code):
                    in_conditional = True
                    branch_populated = False
                    branch_label = f"if (line {lineno})"
                elif re.match(r"^elif\b", code):
                    branch_populated = False
                    branch_label = f"elif (line {lineno})"
                elif re.match(r"^else\b", code):
                    branch_populated = False
                    branch_label = f"else (line {lineno})"
                elif re.match(r"^fi\b", code):
                    in_conditional = False
                    branch_populated = False
                    branch_label = "top-level"

                if "scripts/ci_shard.py" in code and (
                    "mapfile" in code or re.search(r"\bfiles\s*=", code)
                ):
                    if in_conditional:
                        branch_populated = True
                    else:
                        top_level_populated = True

                if re.search(r"\bpytest\b", code):
                    checked_invocations += 1
                    if '"${files[@]}"' not in code:
                        offenders.append(
                            f"ci.yaml:{job_name}/{step_name} {branch_label}: "
                            "sharded pytest invocation does not pass '\"${files[@]}\"'"
                        )
                    elif not (top_level_populated or branch_populated):
                        offenders.append(
                            f"ci.yaml:{job_name}/{step_name} {branch_label}: "
                            'passes "${files[@]}" to pytest, but `files` was never '
                            "populated from scripts/ci_shard.py on this branch"
                        )

    assert checked_invocations >= 4, (
        f"expected at least 4 sharded pytest invocations in ci.yaml (full, smoke, "
        f"load-sensitive, coverage-shard), saw {checked_invocations}"
    )
    assert not offenders, (
        "sharded pytest branch runs without its shard file list populated:\n" + "\n".join(offenders)
    )


def _scope_values(job: _YamlMap) -> list[str]:
    """Every value ``matrix.scope`` takes in this job, including its absence.

    A leg whose matrix carries no ``scope`` key expands it to the empty string,
    so ``""`` is always one of the values and every branch is executed.
    """
    strategy = cast(_YamlMap, job.get("strategy") or {})
    matrix = cast(_YamlMap, strategy.get("matrix") or {})
    values: set[str] = {""}
    declared = matrix.get("scope")
    if isinstance(declared, list):
        values.update(str(value) for value in declared)
    for entry in cast(list[object], matrix.get("include") or []):
        if isinstance(entry, dict) and "scope" in entry:
            values.add(str(cast(_YamlMap, entry)["scope"]))
    return sorted(values)


def _shard_scripts() -> list[tuple[str, str, str]]:
    """(job, branch label, executed script) for every branch that reads the
    shard generator.

    The job and branch set is DERIVED from the workflow, never hand-listed: a
    new sharded job that reads ``scripts/ci_shard.py`` — or the ``test`` job's
    ``full`` branch, whose command changed meaning — is covered without anyone
    remembering to add it here.
    """
    ci = next(wf for wf in _WORKFLOWS if wf.name == "ci.yaml")
    cases: list[tuple[str, str, str]] = []
    for job_name, job in _jobs(ci).items():
        for step in _steps(job):
            raw = str(step.get("run", ""))
            if "scripts/ci_shard.py" not in raw:
                continue
            scopes = _scope_values(job) if "${{ matrix.scope }}" in raw else ["n/a"]
            for scope in scopes:
                script = (
                    raw.replace("${{ matrix.shard }}", "1")
                    .replace("${{ matrix.scope }}", scope)
                    .replace("${{ matrix.python-version }}", "3.12")
                )
                cases.append((job_name, f"scope={scope or '<absent>'}", script))
    assert cases, "no workflow step reads scripts/ci_shard.py; these pins are vacuous"
    return cases


def test_every_sharded_job_uses_only_a_successful_nonempty_shard_list(tmp_path: Path) -> None:
    """A shard-generator failure must stop the job, not turn pytest loose on the
    whole suite or on a truncated list.

    Four failure shapes, over EVERY branch that reads the generator (derived
    from the workflow, including the ``test`` job's ``full`` branch):

    * ``fail`` — prints nothing, exits 42: pipefail must abort the assignment.
    * ``empty`` — succeeds with no output: the explicit ``-z`` guard must stop.
    * ``partial`` — prints PART of a list, then exits 42: the list is non-empty,
      so only exit-status propagation can refuse it. Without this mode,
      ``|| true`` or a ``< <(…)`` refactor keeps the pin green while a dead
      generator's truncated shard runs green.
    * ``success`` — the generated paths reach pytest as SEPARATE arguments, in
      order (``"$#"`` and ``$@`` are read back, not ``"$*"``, which joins them).
    """
    cases = _shard_scripts()
    for index, (job_name, scope, script) in enumerate(cases):
        for mode in ("fail", "empty", "partial", "success"):
            argv_log = tmp_path / f"argv-{index}-{mode}.log"
            harness = f"""
uv() {{
  if [ "${{3:-}}" = "python" ] && [ "${{4:-}}" = "scripts/ci_shard.py" ]; then
    if [ "{mode}" = "fail" ]; then
      echo "synthetic shard failure" >&2
      return 42
    fi
    if [ "{mode}" = "partial" ]; then
      printf 'tests/test_ci_workflow.py\\n'
      echo "synthetic shard failure after partial output" >&2
      return 42
    fi
    if [ "{mode}" = "success" ]; then
      printf 'tests/test_ci_workflow.py\\ntests/test_fv_redlog_guard.py\\n'
    fi
    return 0
  fi
  if [ "${{3:-}}" = "pytest" ]; then
    printf 'ARGC\\t%s\\n' "$#" >> {shlex.quote(str(argv_log))}
    for arg in "$@"; do printf 'ARG\\t%s\\n' "$arg" >> {shlex.quote(str(argv_log))}; done
    return 0
  fi
  return 99
}}
{script}
"""
            proc = subprocess.run(  # noqa: S603  # Why: run the reviewed CI script with a fixed uv stub.
                ["bash", "-c", harness],  # noqa: S607  # Why: CI and the test host resolve bash on PATH.
                cwd=_REPO_ROOT,
                capture_output=True,
                text=True,
                check=False,
            )
            case = f"{job_name}/{scope}"
            if mode == "success":
                assert proc.returncode == 0, proc.stdout + proc.stderr
                lines = argv_log.read_text(encoding="utf-8").splitlines()
                args = [line.split("\t", 1)[1] for line in lines if line.startswith("ARG\t")]
                assert len(args) == int(lines[0].split("\t", 1)[1]), lines
                assert args[:3] == ["run", "--no-sync", "pytest"], args
                assert args[3:5] == [
                    "tests/test_ci_workflow.py",
                    "tests/test_fv_redlog_guard.py",
                ], (
                    f"{case}: pytest did not receive the generated paths as separate "
                    f"arguments; argv={args!r}"
                )
                continue
            assert proc.returncode != 0, (
                f"{case}: a {mode} shard generator let the CI step succeed; "
                "pytest would run without its shard boundary. "
                f"stdout={proc.stdout!r} stderr={proc.stderr!r}"
            )
            assert not argv_log.exists(), (
                f"{case}: a {mode} shard generator still invoked pytest "
                "(a non-empty but truncated list is invisible to the -z check)"
            )


def _lane_positive_markers() -> set[str]:
    """The marker names some CI lane's ``-m`` filter selects POSITIVELY.

    Derived from ci.yaml's own expressions: each ``and`` clause that is not a
    ``not <mark>`` exclusion. A mark that appears only as ``not <mark>`` selects
    nothing — every sharded leg excludes ``integration`` and no lane selects it.
    """
    ci = next(wf for wf in _WORKFLOWS if wf.name == "ci.yaml")
    markers: set[str] = set()
    for job in _jobs(ci).values():
        for step in _steps(job):
            for expression in re.findall(r"""-m\s+["']([^"']+)["']""", str(step.get("run", ""))):
                for clause in re.split(r"\band\b", expression):
                    clause = clause.strip()
                    if not clause or clause.startswith("not "):
                        continue
                    if re.fullmatch(r"[A-Za-z_][\w-]*", clause):
                        markers.add(clause)
    return markers


def _module_marks(path: Path) -> set[str]:
    """Every ``pytest.mark.<name>`` the module mentions, read from the AST."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return {
        node.attr
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Attribute)
        and node.value.attr == "mark"
        and isinstance(node.value.value, ast.Name)
        and node.value.value.id == "pytest"
    }


def test_nested_modules_kept_out_of_marker_lanes_still_have_a_ci_assignment() -> None:
    """The smoke legs used to collect every unmarked nested module as a side
    effect of their missing file list. Sharding must not silently erase those
    modules from CI: each needs a shard, an explicit workflow path, or a marker
    a lane's filter actually SELECTS.

    Carrying a mark is not being selected by one: 17 ``tests/web_admin``
    modules carry ``pytestmark = pytest.mark.integration`` alone, and every
    ci.yaml filter excludes ``integration`` (it appears only as ``not
    integration``). Treating the substring ``pytestmark`` as an assignment
    excuses exactly the modules this pin exists to protect."""
    from scripts.ci_shard import _partition

    sharded = {path for shard in _partition(4) for path in shard}
    workflow_text = "\n".join(path.read_text(encoding="utf-8") for path in _WORKFLOWS)
    lane_markers = _lane_positive_markers()
    unassigned = []
    for directory in ("compat", "web_admin", "web_progress"):
        for path in (_REPO_ROOT / "tests" / directory).glob("test_*.py"):
            relative = path.relative_to(_REPO_ROOT).as_posix()
            if path in sharded or relative in workflow_text:
                continue
            if _module_marks(path) & lane_markers:
                continue
            unassigned.append(relative)

    assert not unassigned, (
        "these previously whole-suite smoke modules have no shard, explicit "
        f"workflow path, or marker a lane selects: {unassigned}"
    )


def test_the_nested_assignment_pin_names_a_module_only_an_integration_mark_excuses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Drive the assignment pin through the regression it guards: discovery
    reverting to the pre-change top-level ``glob``. The pin must name a module
    whose only mark (``integration``) no ci.yaml filter selects — the shape the
    old substring escape hatch silently excused."""
    from scripts import ci_shard

    top_level = sorted(ci_shard.TESTS.glob("test_*.py"))
    monkeypatch.setattr(ci_shard, "_partition", lambda _total: [top_level])

    with pytest.raises(AssertionError) as failure:
        test_nested_modules_kept_out_of_marker_lanes_still_have_a_ci_assignment()

    orphan = "tests/web_admin/test_admin_js_on_hypertables.py"
    assert orphan in str(failure.value), (
        f"{orphan} is selected by no lane under the pre-change discovery (its only "
        "mark is `integration`, which every ci.yaml filter excludes), so the "
        f"assignment pin must name it: {failure.value}"
    )


def test_the_shard_partition_does_not_depend_on_discovery_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Twenty runner-isolated legs each invoke ``scripts/ci_shard.py`` and trust
    the other nineteen computed the identical split; a disagreement lands a
    module in two legs or in none, and **no leg fails**.

    The partition's order must therefore be a total order over the module set —
    ``(-weight, full path)``, never the basename (recursive discovery makes
    same-basename pairs reachable, and two can tie on weight). Reversing the
    input must produce the identical split."""
    from scripts import ci_shard

    modules = ci_shard._modules()
    assert len(modules) > 1, "discovery found no modules; the comparison would be vacuous"
    baseline = ci_shard._partition(4)

    monkeypatch.setattr(
        ci_shard, "_modules", lambda *, include_system_e2e=False: list(reversed(modules))
    )
    reordered = ci_shard._partition(4)

    differing = sorted(
        path.relative_to(ci_shard.ROOT).as_posix()
        for shard_before, shard_after in zip(baseline, reordered, strict=True)
        for path in set(shard_before) ^ set(shard_after)
    )
    assert reordered == baseline, (
        "the partition changed when discovery returned the same modules in a "
        "different order, so two legs on different filesystems can pack different "
        "splits and no leg would red: " + ", ".join(differing)
    )


def test_load_sensitive_system_modules_are_assigned_to_the_serial_shards() -> None:
    """The system-e2e job excludes ``load_sensitive`` because the serial
    load-sensitive job owns those tests. That ownership is real only when the
    shard generator hands their modules to that job (via ``--include-system-e2e``
    paired with pytest's ``--system-e2e``), while keeping ``tests/system_e2e``
    OUT of the default shard list used by ``test`` and ``coverage-shard`` (where
    explicit CLI paths would import ``tests/system_e2e/_wf_app.py`` before
    deselection and collide with ``examples/deep_research.py`` in the global
    workflow registry)."""
    from scripts.ci_shard import _partition

    marked = []
    for path in (_REPO_ROOT / "tests" / "system_e2e").glob("test_*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        if any(
            isinstance(node, ast.Attribute) and node.attr == "load_sensitive"
            for node in ast.walk(tree)
        ):
            marked.append(path)
    assert marked, "no load-sensitive system-e2e modules found; this assignment pin is vacuous"

    default_sharded = {path for shard in _partition(4) for path in shard}
    leaked_system = sorted(
        path.relative_to(_REPO_ROOT).as_posix()
        for path in default_sharded
        if path.relative_to(_REPO_ROOT / "tests").parts[0] == "system_e2e"
    )
    assert not leaked_system, (
        "default shard list must never pass tests/system_e2e paths to jobs without "
        "--system-e2e (explicit CLI args import tests/system_e2e/_wf_app.py before "
        f"deselection and pollute the global workflow registry): {leaked_system}"
    )

    sharded = {path for shard in _partition(4, include_system_e2e=True) for path in shard}
    missing = sorted(
        path.relative_to(_REPO_ROOT).as_posix() for path in marked if path not in sharded
    )
    assert not missing, (
        "these load-sensitive system-e2e modules are excluded from the system-e2e "
        "job and absent from the serial job's shard lists, so no CI lane runs them: "
        f"{missing}"
    )

    ci = next(workflow for workflow in _WORKFLOWS if workflow.name == "ci.yaml")
    jobs = _jobs(ci)
    system_scripts = [str(step.get("run", "")) for step in _steps(jobs["system-e2e"])]
    assert any(
        "--system-e2e" in script and '-m "system and not load_sensitive"' in script
        for script in system_scripts
    ), "the system-e2e job must retain the marker exclusion that transfers ownership"

    load_script = next(
        str(step.get("run", ""))
        for step in _steps(jobs["load-sensitive"])
        if "scripts/ci_shard.py" in str(step.get("run", ""))
    )
    assert "--include-system-e2e" in load_script, (
        "load-sensitive must pass --include-system-e2e to scripts/ci_shard.py so "
        "load-sensitive system-e2e modules enter its serial shards"
    )
    assert "--system-e2e" in load_script, (
        "the serial shard list names system modules, but without --system-e2e pytest "
        "deselects every one of them"
    )
    assert '-m "load_sensitive and not timescale"' in load_script
    for job_name in ("test", "coverage-shard"):
        script = next(
            str(step.get("run", ""))
            for step in _steps(jobs[job_name])
            if "scripts/ci_shard.py" in str(step.get("run", ""))
        )
        assert "--include-system-e2e" not in script, (
            f"{job_name} must not pass --include-system-e2e (it does not pass --system-e2e)"
        )
        assert "--system-e2e" not in script, (
            f"{job_name} would run the load-sensitive system tier in parallel rather "
            "than leaving it to the serial lane"
        )


def test_the_shard_partition_covers_the_default_tier_but_not_the_optin_lanes() -> None:
    """The shard list IS the file list the sharded legs hand to pytest, so
    discovery decides what CI executes: a module it omits runs nowhere, and a
    module from an opt-in lane (``--e2e``, ``--otel-validation``, or
    ``--system-e2e`` without ``--include-system-e2e``) must not be passed as an
    explicit CLI path to legs that cannot run it. Both the default partition and
    the ``--include-system-e2e`` partition are pinned in both directions."""
    from scripts.ci_shard import _DEDICATED_LANE_DIRS, _modules

    tests_root = _REPO_ROOT / "tests"
    discovered_default = {path.relative_to(_REPO_ROOT).as_posix() for path in _modules()}
    discovered_with_sys = {
        path.relative_to(_REPO_ROOT).as_posix() for path in _modules(include_system_e2e=True)
    }
    leaked = sorted(
        relative
        for relative in discovered_with_sys
        if _DEDICATED_LANE_DIRS.intersection(Path(relative).relative_to("tests").parts[:-1])
    )
    assert not leaked, (
        "the shard partition pulls opt-in-lane modules into legs that cannot run "
        f"them (their own jobs pass the opt-in flag): {leaked}"
    )
    expected_default = set()
    expected_with_sys = set()
    for path in tests_root.rglob("test_*.py"):
        relative = path.relative_to(tests_root)
        if _DEDICATED_LANE_DIRS.intersection(relative.parts[:-1]):
            continue
        rel_posix = path.relative_to(_REPO_ROOT).as_posix()
        if relative.parts[0] == "system_e2e":
            if "pytest.mark.load_sensitive" in path.read_text(encoding="utf-8"):
                expected_with_sys.add(rel_posix)
            continue
        expected_default.add(rel_posix)
        expected_with_sys.add(rel_posix)
    assert discovered_default == expected_default, (
        "the default shard partition no longer covers exactly the default tier: "
        f"missing={sorted(expected_default - discovered_default)}, "
        f"unexpected={sorted(discovered_default - expected_default)}"
    )
    assert discovered_with_sys == expected_with_sys, (
        "the --include-system-e2e shard partition no longer covers exactly the "
        "default tier plus load-sensitive system-e2e modules: "
        f"missing={sorted(expected_with_sys - discovered_with_sys)}, "
        f"unexpected={sorted(discovered_with_sys - expected_with_sys)}"
    )


# --- release supply chain: SBOM artifact and container image scan ------------------------------


def test_publish_generates_the_sbom_from_the_lockfile_outside_dist() -> None:
    """The release SBOM must (a) come from the locked dependency set, (b) never land in
    dist/ (that directory is fed straight to pypa/gh-action-pypi-publish, which must
    see only the wheel and sdist), and (c) be uploaded as its own artifact."""
    publish = next(wf for wf in _WORKFLOWS if wf.name == "publish.yml")
    build_job = _jobs(publish)["build"]
    scripts = [str(step.get("run", "")) for step in _steps(build_job)]
    sbom_scripts = [s for s in scripts if "uv export" in s]
    assert sbom_scripts, "publish.yml no longer generates a CycloneDX SBOM"
    script = sbom_scripts[0]
    assert "--format cyclonedx1.5" in script, "the SBOM is no longer CycloneDX 1.5"
    assert "--locked" in script, (
        "the SBOM export must be --locked: an unlocked export can describe a dependency "
        "set uv.lock never resolved"
    )
    assert "--all-extras" in script, (
        "the release SBOM must cover every runtime extra (`--all-extras`): `--no-dev` alone "
        "describes a core-only install, so an adopter's otel/redis/fastapi install has no "
        "bill of materials"
    )
    assert "--no-dev" in script, (
        "uv export includes the default development group unless --no-dev disables it; "
        "--all-extras controls optional runtime dependencies independently"
    )
    assert "sbom/" in script, "the SBOM must be written under sbom/, not dist/"

    uploads = {
        str(cast(_YamlMap, step.get("with") or {}).get("name", "")): str(
            cast(_YamlMap, step.get("with") or {}).get("path", "")
        )
        for step in _steps(build_job)
        if "upload-artifact" in str(step.get("uses", ""))
    }
    assert uploads.get("release-sbom") == "sbom/", (
        f"the SBOM must ride its own release-sbom artifact; uploads={uploads!r}"
    )
    assert uploads.get("release-dist") == "dist/", (
        f"release-dist must stay strictly dist/ for the PyPI publisher; uploads={uploads!r}"
    )

    retention = {
        str(cast(_YamlMap, step.get("with") or {}).get("name", "")): cast(
            _YamlMap, step.get("with") or {}
        ).get("retention-days")
        for step in _steps(build_job)
        if "upload-artifact" in str(step.get("uses", ""))
    }
    assert retention.get("release-sbom") == 90, (
        "the release SBOM must outlive the run that produced it (90 days): an operator "
        f"auditing an installed release months later needs it; got {retention.get('release-sbom')!r}"
    )


def test_release_sbom_excludes_development_dependencies_and_includes_extras(
    tmp_path: Path,
) -> None:
    """Inspect the exporter's output, not assumptions about independent uv flags.

    The release bill of materials must cover every installable extra without listing
    pytest, MkDocs, type checkers, and the rest of the development environment as
    release runtime components.
    """
    publish = next(wf for wf in _WORKFLOWS if wf.name == "publish.yml")
    script = next(
        str(step.get("run", ""))
        for step in _steps(_jobs(publish)["build"])
        if "uv export" in str(step.get("run", ""))
    )
    command = next(
        line.strip() for line in script.splitlines() if line.strip().startswith("uv export ")
    )
    output = tmp_path / "release.cdx.json"
    command = command.replace("sbom/sbom.cdx.json", shlex.quote(str(output)))

    proc = subprocess.run(  # noqa: S603  # Why: execute the checked-in export command against the locked project.
        ["bash", "-c", command],  # noqa: S607  # Why: the workflow runs this shell on PATH.
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=120,
    )

    assert proc.returncode == 0, proc.stdout + proc.stderr
    document = json.loads(output.read_text(encoding="utf-8"))
    components = {
        str(component.get("name"))
        for component in document.get("components", [])
        if isinstance(component, dict)
    }
    assert {"asyncpg", "redis", "fastapi", "hvac"} <= components
    assert components.isdisjoint({"pytest", "mkdocs", "pyright", "testcontainers", "ruff"}), (
        "the release SBOM includes development-only components; --all-extras does not "
        "disable uv's default dev group"
    )


def test_publish_attaches_the_sbom_to_the_github_release() -> None:
    """An artifact nobody can find is not a released bill of materials.

    The publish job downloads the release-sbom artifact and attaches it to the GitHub
    release before publishing, so the SBOM sits beside the files an operator installed.
    A tag push has no GitHub release yet (release-please owns creating it), so the step
    reports that case rather than failing: the release-sbom artifact is the durable
    copy there.
    """
    publish = next(wf for wf in _WORKFLOWS if wf.name == "publish.yml")
    job = _jobs(publish)["publish"]
    downloaded = {
        str(cast(_YamlMap, step.get("with") or {}).get("name", ""))
        for step in _steps(job)
        if "download-artifact" in str(step.get("uses", ""))
    }
    assert "release-sbom" in downloaded, (
        "the publish job never downloads the release SBOM, so it cannot attach it: "
        f"downloads={sorted(downloaded)}"
    )
    attach_steps = [step for step in _steps(job) if "gh release upload" in str(step.get("run", ""))]
    assert attach_steps, "publish.yml no longer attaches the SBOM to the GitHub release"
    attach = str(attach_steps[0].get("run", ""))
    assert "sbom/sbom.cdx.json" in attach, attach
    assert "gh release view" in attach, (
        "the attachment must tolerate a tag with no GitHub release yet (gh release "
        "view), instead of failing the publish step or fabricating a release"
    )
    attach_env = cast(_YamlMap, attach_steps[0].get("env") or {})
    assert attach_env.get("GH_REPO") == "${{ github.repository }}", (
        "the publish job has no checkout, so gh cannot infer a repository from a git "
        "remote; without GH_REPO the release lookup fails and the SBOM is never attached"
    )
    permissions = cast(_YamlMap, job.get("permissions") or {})
    assert permissions.get("contents") == "write", (
        "attaching a release asset needs contents: write on the publish job"
    )


@pytest.mark.parametrize(
    ("mode", "expected_returncode", "expected_uploads"),
    [
        pytest.param("exists", 0, 1, id="existing-release-is-attached"),
        pytest.param("missing", 0, 0, id="absent-release-is-tolerated"),
        pytest.param("lookup-error", 1, 0, id="lookup-error-stops-publish"),
    ],
)
def test_sbom_attachment_distinguishes_a_missing_release_from_a_lookup_failure(
    mode: str, expected_returncode: int, expected_uploads: int, tmp_path: Path
) -> None:
    """Only a genuinely absent release may take the artifact-only path.

    A network error, an auth failure, or gh's inability to resolve a repository is
    not evidence that the release is absent. The checked-in shell runs against a
    fixed gh double so those outcomes cannot all collapse into a successful skip.
    """
    publish = next(wf for wf in _WORKFLOWS if wf.name == "publish.yml")
    step = next(
        step
        for step in _steps(_jobs(publish)["publish"])
        if "gh release upload" in str(step.get("run", ""))
    )
    calls = tmp_path / "gh-calls.txt"
    gh = """
gh() {
  printf '%s\\n' "$*" >> "${GH_CALL_LOG}"
  if [ "${1:-} ${2:-}" = "release view" ]; then
    if [ "${GH_MODE}" = "exists" ]; then
      return 0
    fi
    if [ "${GH_MODE}" = "missing" ]; then
      echo "release not found" >&2
    else
      echo "error connecting to api.github.com" >&2
    fi
    return 1
  fi
  if [ "${1:-} ${2:-}" = "release upload" ]; then
    return 0
  fi
  return 99
}
"""
    proc = subprocess.run(  # noqa: S603  # Why: execute the reviewed release shell with a fixed gh double.
        ["bash", "-c", gh + str(step.get("run", ""))],  # noqa: S607  # Why: the workflow itself runs this script with bash on PATH.
        cwd=tmp_path,
        env={
            **os.environ,
            "GH_CALL_LOG": str(calls),
            "GH_MODE": mode,
            "GH_REPO": "owner/repo",
            "TAG_NAME": "v1.2.3",
        },
        capture_output=True,
        text=True,
        check=False,
    )

    assert proc.returncode == expected_returncode, proc.stdout + proc.stderr
    recorded = calls.read_text(encoding="utf-8").splitlines() if calls.exists() else []
    uploads = [call for call in recorded if call.startswith("release upload ")]
    assert len(uploads) == expected_uploads, recorded
    if mode == "exists":
        assert uploads == ["release upload v1.2.3 sbom/sbom.cdx.json --clobber"]
    if mode == "lookup-error":
        assert "error connecting to api.github.com" in proc.stderr


def test_publish_scans_the_container_image_in_a_job_that_never_sees_the_artifacts() -> None:
    """The image vulnerability scan must run on the image the build produced, and the
    third-party scanner action must not run in the job that produced the wheel and
    sdist: a compromised scanner step would otherwise sit one step away from
    ``upload-artifact dist/``, and a green scan would say nothing about the wheel that
    was actually published."""
    publish = next(wf for wf in _WORKFLOWS if wf.name == "publish.yml")
    jobs = _jobs(publish)
    assert "container-scan" in jobs, "publish.yml no longer builds and scans the release image"
    assert jobs["container-scan"].get("timeout-minutes") is not None, (
        "a wedged image build or scanner must not hold the release open for GitHub's "
        "six-hour default"
    )
    scan_steps = _steps(jobs["container-scan"])
    build_index = next(
        i for i, step in enumerate(scan_steps) if "docker build" in str(step.get("run", ""))
    )
    scan_index = next(
        (
            i
            for i, step in enumerate(scan_steps)
            if "aquasecurity/trivy-action" in str(step.get("uses", ""))
        ),
        None,
    )
    assert scan_index is not None, "publish.yml no longer scans the release image"
    assert scan_index > build_index, "the image scan must run after docker build"
    scan = scan_steps[scan_index]
    uses = str(scan.get("uses", ""))
    assert re.search(r"@[0-9a-f]{40}$", uses), (
        f"the scanner action is {uses!r}: a third-party action that can fail a release must "
        "be pinned by commit SHA, not a mutable tag"
    )
    scan_with = cast(_YamlMap, scan.get("with") or {})
    assert scan_with.get("version"), (
        "the Trivy binary version must be pinned explicitly; the action otherwise installs "
        "whatever its own release defaulted to, so the scanner can change under a fixed pin"
    )
    image_ref = str(scan_with.get("image-ref", ""))
    assert image_ref == "taskq-worker:${{ github.sha }}", (
        f"the scan targets {image_ref!r}, not the image docker build produces"
    )
    assert scan_with.get("exit-code") == "1", (
        "a vulnerability scan without exit-code=1 is informational, not a release gate"
    )
    assert scan_with.get("severity") == "CRITICAL,HIGH"
    assert scan_with.get("ignore-unfixed") is True

    # The isolation itself: no step in the scan job touches the release artifacts.
    for step in scan_steps:
        run = str(step.get("run", ""))
        assert "upload-artifact" not in str(step.get("uses", "")), step
        assert "dist/" not in run, (
            "the container-scan job must not read or write dist/: it exists so a "
            f"third-party scanner cannot touch the artifacts the release publishes: {run!r}"
        )
    needs = jobs["publish"].get("needs")
    assert isinstance(needs, list) and {
        "build",
        "container-scan",
        "verify-ci-green",
    } <= set(map(str, needs)), (
        "publish must wait for the build, the container scan and the CI-green gate; "
        f"needs={needs!r}"
    )


# --- the release gate -------------------------------------------------------------------------

#: The lanes `ci.yaml`'s `build` job must wait for. The release path publishes an
#: artifact only after `build` is green, so a lane outside this set can be red
#: while a release ships.
_REQUIRED_BUILD_NEEDS = frozenset(
    {
        "lint",
        "typecheck",
        "type-probes",
        "test",
        "security",
        "coverage",
        "load-sensitive",
        "migrations",
        "test-timescale",
        "system-e2e",
        "pg19-capabilities",
        "pg18-6-regression",
        "docs-examples",
        "admin-css-drift",
    }
)


def test_the_build_job_gates_on_every_modernization_lane() -> None:
    """`build` is the check the release gate reads, so its `needs` IS the gate.

    A lane left out of `needs` keeps its own red checkmark while `build` stays
    green, and `verify-ci-green` then authorises a release whose modernized
    surfaces are broken. Every declared lane must also still exist as a job -
    a renamed job would otherwise silently stop gating anything.
    """
    ci = next(wf for wf in _WORKFLOWS if wf.name == "ci.yaml")
    jobs = _jobs(ci)
    needs = jobs["build"].get("needs")
    assert isinstance(needs, list), f"ci.yaml:build no longer declares needs: {needs!r}"
    declared = set(map(str, needs))
    assert declared >= _REQUIRED_BUILD_NEEDS, (
        "ci.yaml:build no longer waits for these modernization/regression lanes: "
        f"{sorted(_REQUIRED_BUILD_NEEDS - declared)}"
    )
    missing = declared - set(jobs)
    assert not missing, f"ci.yaml:build needs jobs that do not exist: {sorted(missing)}"


def _verify_ci_green_step() -> _YamlMap:
    publish = next(wf for wf in _WORKFLOWS if wf.name == "publish.yml")
    jobs = _jobs(publish)
    assert "verify-ci-green" in jobs, "publish.yml no longer verifies the tagged commit's CI run"
    return next(
        step
        for step in _steps(jobs["verify-ci-green"])
        if "Verify the tagged commit" in str(step.get("name", ""))
    )


def test_the_release_gate_is_event_driven_with_zero_polling() -> None:
    """publish.yml triggers via workflow_run on green CI completion and verifies
    CI in a single shot with no polling loop or multi-hour timeout."""
    publish = next(wf for wf in _WORKFLOWS if wf.name == "publish.yml")
    triggers = _on_triggers(publish)
    workflow_run = cast(_YamlMap, triggers.get("workflow_run") or {})
    assert workflow_run.get("workflows") == ["CI"], workflow_run
    assert workflow_run.get("types") == ["completed"], workflow_run
    assert workflow_run.get("branches") == ["main"], workflow_run

    jobs = _jobs(publish)
    verify_job = jobs["verify-ci-green"]
    assert int(verify_job.get("timeout-minutes") or 0) <= 10, verify_job
    step = _verify_ci_green_step()
    env = cast(_YamlMap, step.get("env") or {})
    script = str(step.get("run", ""))
    assert "CI_GREEN_POLL_SECONDS" not in env, env
    assert "sleep " not in script, script
    assert "while " not in script, script

    resolve_job = jobs["resolve-release"]
    assert int(resolve_job.get("timeout-minutes") or 0) <= 10, resolve_job

    # Build and container-scan must wait for the cheap verify-ci-green gate.
    for job_name in ("build", "container-scan"):
        job_needs = jobs[job_name].get("needs")
        assert isinstance(job_needs, list) and "verify-ci-green" in map(str, job_needs), (
            f"{job_name} must wait for verify-ci-green: needs={job_needs!r}"
        )

    # release-please-action holds write/id-token permissions and must be SHA-pinned.
    release_please = next(wf for wf in _WORKFLOWS if wf.name == "release-please.yml")
    rp_step = next(
        step
        for step in _steps(_jobs(release_please)["release-please"])
        if "release-please-action" in str(step.get("uses", ""))
    )
    assert re.search(r"@[0-9a-f]{40}$", str(rp_step.get("uses", ""))), rp_step


def test_the_release_gate_reads_its_permissions_and_fails_closed_by_construction() -> None:
    """The gate's shape: the APIs it reads, and the workflow it reads them for.

    By workflow FILE, not by check-run name: publish.yml has its own ``build``
    job on the same commit, so a name match could read the other job's verdict.
    """
    publish = next(wf for wf in _WORKFLOWS if wf.name == "publish.yml")
    job = _jobs(publish)["verify-ci-green"]
    permissions = cast(_YamlMap, job.get("permissions") or {})
    assert permissions.get("checks") == "read", permissions
    assert permissions.get("actions") == "read", permissions
    assert permissions.get("contents") == "read", permissions
    release_please = next(wf for wf in _WORKFLOWS if wf.name == "release-please.yml")
    caller_permissions = cast(_YamlMap, _load_yaml(release_please).get("permissions") or {})
    assert caller_permissions.get("actions") == "read", caller_permissions
    assert caller_permissions.get("checks") == "read", caller_permissions
    script = str(_verify_ci_green_step().get("run", ""))
    assert "actions/workflows/ci.yaml/runs" in script, script
    assert 'select(.head_sha == $sha and .event == "push")' in script, script
    assert "actions/runs/${run_id}/jobs" in script, script
    assert 'select(.name == "build")' in script, (
        "the gate must identify ci.yaml's build job by name inside the run it resolved"
    )
    assert 'select(.name == "build" and .app.slug' not in script, (
        "a check-run name match cannot tell ci.yaml's build job from publish.yml's"
    )


@pytest.mark.parametrize(
    ("mode", "expected_returncode"),
    [
        pytest.param("green", 0, id="green-run-publishes"),
        pytest.param("paged-green", 0, id="older-green-run-survives-pagination"),
        pytest.param(
            "green-then-cancelled",
            0,
            id="earlier-green-run-survives-newer-cancelled-rerun",
        ),
        pytest.param("no-run", 1, id="missing-run-fails-closed"),
        pytest.param("run-red", 1, id="red-workflow-fails-closed"),
        pytest.param("run-cancelled", 1, id="cancelled-workflow-fails-closed"),
        pytest.param("build-red", 1, id="red-build-job-fails-closed"),
        pytest.param("build-missing", 1, id="missing-build-job-fails-closed"),
        pytest.param("other-sha-green", 1, id="another-commits-green-run-is-not-evidence"),
        pytest.param("pull-request-green", 1, id="a-pr-merge-check-is-not-the-tagged-tree"),
        pytest.param("in-progress", 1, id="in-progress-run-fails-fast-without-polling"),
        pytest.param("api-error", 1, id="unreadable-api-fails-closed"),
        pytest.param("jobs-api-error", 1, id="unreadable-jobs-api-fails-closed"),
    ],
)
def test_the_release_gate_only_authorises_a_green_ci_build(
    mode: str, expected_returncode: int, tmp_path: Path
) -> None:
    """Run the checked-in shell against a fixed gh double and a real tagged repo.

    Every non-success outcome fails closed immediately (no polling): a failure,
    a cancellation, a green workflow whose ``build`` job failed, no run at all,
    an in-progress run, an unreadable API, and a pull-request run (whose
    head_sha names the PR head while checkout tests the merge commit).
    """
    step = _verify_ci_green_step()
    repo = tmp_path / "repo"
    repo.mkdir()

    def _git(*args: str) -> None:
        proc = subprocess.run(  # noqa: S603  # Why: fixed argv against a throwaway repo this test created.
            ["git", "-C", str(repo), *args],  # noqa: S607  # Why: git from PATH, as the workflow's own checkout uses it.
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr

    _git("init", "-q")
    (repo / "file.txt").write_text("x", encoding="utf-8")
    _git("add", "file.txt")
    _git("-c", "user.email=t@example.com", "-c", "user.name=t", "commit", "-q", "-m", "c")
    _git("tag", "v1.2.3")
    sha = subprocess.run(  # noqa: S603  # Why: fixed argv against the test's own repo.
        ["git", "-C", str(repo), "rev-parse", "HEAD"],  # noqa: S607  # Why: git from PATH.
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()

    def _run(status: str, conclusion: str, *, event: str = "push") -> str:
        return json.dumps(
            {
                "workflow_runs": [
                    {
                        "id": 77,
                        "head_sha": sha,
                        "event": event,
                        "status": status,
                        "conclusion": conclusion,
                        "created_at": "2026-01-01T00:00:00Z",
                    }
                ]
            }
        )

    empty = json.dumps({"workflow_runs": []})
    gh = """
gh() {
  printf '%s\\n' "$*" >> "${GH_CALL_LOG}"
  case "$*" in
    *"/actions/workflows/ci.yaml/runs"*)
      case "${GH_MODE}" in
        no-run) printf '%s' "${GH_EMPTY_RUNS}" ;;
        run-red) printf '%s' "${GH_RED_RUNS}" ;;
        run-cancelled) printf '%s' "${GH_CANCELLED_RUNS}" ;;
        other-sha-green) printf '%s' "${GH_OTHER_SHA_RUNS}" ;;
        pull-request-green) printf '%s' "${GH_PR_GREEN_RUNS}" ;;
        green-then-cancelled) printf '%s' "${GH_GREEN_THEN_CANCELLED_RUNS}" ;;
        build-red|build-missing|jobs-api-error|green) printf '%s' "${GH_GREEN_RUNS}" ;;
        paged-green) printf '%s' "${GH_PAGED_RUNS}" ;;
        in-progress) printf '%s' "${GH_IN_PROGRESS_RUNS}" ;;
        api-error) echo "error connecting to api.github.com" >&2; return 1 ;;
      esac
      return 0 ;;
    *)
      if [ "${GH_MODE}" = "jobs-api-error" ]; then
        echo "error connecting to api.github.com" >&2
        return 1
      fi
      printf '%s' "${GH_JOBS_JSON}"
      return 0 ;;
  esac
}
"""
    facts = {
        "GH_EMPTY_RUNS": empty,
        "GH_RED_RUNS": _run("completed", "failure"),
        "GH_CANCELLED_RUNS": _run("completed", "cancelled"),
        "GH_GREEN_RUNS": _run("completed", "success"),
        # A later cancelled re-run for the same commit must not hide the older
        # green run that already proved it.
        "GH_GREEN_THEN_CANCELLED_RUNS": json.dumps(
            {
                "workflow_runs": [
                    {
                        "id": 77,
                        "head_sha": sha,
                        "event": "push",
                        "status": "completed",
                        "conclusion": "success",
                        "created_at": "2026-01-01T00:00:00Z",
                    },
                    {
                        "id": 78,
                        "head_sha": sha,
                        "event": "push",
                        "status": "completed",
                        "conclusion": "cancelled",
                        "created_at": "2026-01-02T00:00:00Z",
                    },
                ]
            }
        ),
        "GH_OTHER_SHA_RUNS": _run("completed", "success").replace(sha, "0" * 40),
        # A pull_request run's head_sha is the PR head, but this workflow's
        # default actions/checkout tests the ephemeral merge commit instead.
        "GH_PR_GREEN_RUNS": _run("completed", "success", event="pull_request"),
        "GH_IN_PROGRESS_RUNS": _run("in_progress", "none"),
        # gh --paginate emits one JSON document per page. The first page has
        # no evidence for this SHA; the green run is reachable on the next.
        "GH_PAGED_RUNS": empty + "\n" + _run("completed", "success"),
        "GH_JOBS_JSON": json.dumps(
            {
                "jobs": []
                if mode == "build-missing"
                else [
                    {
                        "name": "build",
                        "status": "completed",
                        "conclusion": "failure" if mode == "build-red" else "success",
                    }
                ]
            }
        ),
    }
    env = {
        **os.environ,
        "GH_CALL_LOG": str(tmp_path / "gh-calls.txt"),
        "GH_MODE": mode,
        "GH_REPO": "owner/repo",
        "TAG_NAME": "v1.2.3",
        **facts,
    }
    proc = subprocess.run(  # noqa: S603  # Why: execute the reviewed release shell with a fixed gh double.
        ["bash", "-c", gh + str(step.get("run", ""))],  # noqa: S607  # Why: the workflow runs this script with bash on PATH.
        cwd=repo,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )

    assert proc.returncode == expected_returncode, proc.stdout + proc.stderr
    if expected_returncode == 0:
        assert "refusing to publish" not in proc.stdout
        calls = (tmp_path / "gh-calls.txt").read_text(encoding="utf-8")
        assert "actions/runs/77/jobs?filter=latest&per_page=100" in calls
        assert "api --paginate repos/owner/repo/actions/workflows/ci.yaml/runs" in calls
    else:
        assert "::error::" in proc.stdout, proc.stdout


@pytest.mark.parametrize(
    ("event_name", "wf_event", "wf_conclusion", "tags", "pypi_status", "want_rc", "want_publish"),
    [
        pytest.param("push", "", "", ["v1.2.3"], "404", 0, "true", id="direct-tag-push"),
        pytest.param(
            "push", "", "", ["v1.2.3"], "200", 0, "false", id="direct-tag-already-on-pypi-skips"
        ),
        pytest.param(
            "workflow_run",
            "push",
            "success",
            ["v1.2.3"],
            "404",
            0,
            "true",
            id="green-ci-unpublished-tag",
        ),
        pytest.param(
            "workflow_run",
            "push",
            "success",
            [],
            "404",
            0,
            "false",
            id="green-ci-untagged-commit-skips",
        ),
        pytest.param(
            "workflow_run",
            "push",
            "success",
            ["v1.2.3"],
            "200",
            0,
            "false",
            id="green-ci-already-on-pypi-skips",
        ),
        pytest.param(
            "workflow_run", "push", "failure", ["v1.2.3"], "404", 0, "false", id="red-ci-skips"
        ),
        pytest.param(
            "workflow_run",
            "pull_request",
            "success",
            ["v1.2.3"],
            "404",
            0,
            "false",
            id="pr-ci-skips",
        ),
        pytest.param(
            "workflow_run",
            "push",
            "success",
            ["v1.2.3", "v1.2.4"],
            "404",
            1,
            None,
            id="ambiguous-multi-tag-fails",
        ),
        pytest.param(
            "workflow_run",
            "push",
            "success",
            ["v1.2.3"],
            "503",
            1,
            None,
            id="pypi-outage-fails-closed",
        ),
    ],
)
def test_publish_resolve_release_handles_workflow_run_and_direct_events(
    event_name: str,
    wf_event: str,
    wf_conclusion: str,
    tags: list[str],
    pypi_status: str,
    want_rc: int,
    want_publish: str | None,
    tmp_path: Path,
) -> None:
    """Run resolve-release's checked-in shell against a real git repo and a fixed curl double."""
    publish = next(wf for wf in _WORKFLOWS if wf.name == "publish.yml")
    step = next(
        step for step in _steps(_jobs(publish)["resolve-release"]) if step.get("id") == "resolve"
    )
    repo = tmp_path / "repo"
    repo.mkdir()
    for args in (["init", "-q"],):
        subprocess.run(  # noqa: S603  # Why: fixed argv against throwaway repo created by this test.
            ["git", "-C", str(repo), *args],  # noqa: S607  # Why: git from PATH, matching workflow checkout.
            check=True,
        )
    (repo / "file.txt").write_text("x", encoding="utf-8")
    subprocess.run(  # noqa: S603  # Why: fixed argv against throwaway repo created by this test.
        ["git", "-C", str(repo), "add", "file.txt"],  # noqa: S607  # Why: git from PATH.
        check=True,
    )
    subprocess.run(  # noqa: S603  # Why: fixed argv against throwaway repo created by this test.
        [  # noqa: S607  # Why: git from PATH.
            "git",
            "-C",
            str(repo),
            "-c",
            "user.email=t@example.com",
            "-c",
            "user.name=t",
            "commit",
            "-q",
            "-m",
            "c",
        ],
        check=True,
    )
    for tag in tags:
        subprocess.run(  # noqa: S603  # Why: fixed argv against throwaway repo created by this test.
            ["git", "-C", str(repo), "tag", tag],  # noqa: S607  # Why: git from PATH.
            check=True,
        )
    sha = subprocess.run(  # noqa: S603  # Why: fixed argv against throwaway repo created by this test.
        ["git", "-C", str(repo), "rev-parse", "HEAD"],  # noqa: S607  # Why: git from PATH.
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()

    gh_output = tmp_path / "github_output.txt"
    gh_output.write_text("", encoding="utf-8")
    curl_stub = f'curl() {{ printf "%s" "{pypi_status}"; }}\n'
    env = {
        **os.environ,
        "GITHUB_OUTPUT": str(gh_output),
        "EVENT_NAME": event_name,
        "INPUT_TAG_NAME": "",
        "GITHUB_REF_NAME": tags[0] if tags else "",
        "WORKFLOW_RUN_EVENT": wf_event,
        "WORKFLOW_RUN_CONCLUSION": wf_conclusion,
        "WORKFLOW_RUN_SHA": sha,
        "DIST_NAME": "taskq-py",
    }
    proc = subprocess.run(  # noqa: S603  # Why: execute reviewed workflow shell with a fixed curl double.
        ["bash", "-c", curl_stub + str(step.get("run", ""))],  # noqa: S607  # Why: bash from PATH.
        cwd=repo,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert proc.returncode == want_rc, proc.stdout + proc.stderr
    if want_publish is not None:
        outputs = dict(
            line.split("=", 1)
            for line in gh_output.read_text(encoding="utf-8").splitlines()
            if "=" in line
        )
        assert outputs.get("should_publish") == want_publish, outputs
        if want_publish == "true":
            assert outputs.get("tag_name") == "v1.2.3", outputs


@pytest.mark.parametrize(
    ("ci_status", "ci_conclusion", "want_already_green"),
    [
        pytest.param("in_progress", "none", "false", id="in-progress-defers-to-workflow-run"),
        pytest.param("completed", "success", "true", id="already-green-hands-off-directly"),
        pytest.param("completed", "failure", "false", id="red-ci-does-not-hand-off"),
    ],
)
def test_release_please_check_ci_hands_off_only_when_ci_already_green(
    ci_status: str,
    ci_conclusion: str,
    want_already_green: str,
    tmp_path: Path,
) -> None:
    """release-please checks ci.yaml in one shot (zero polling): if CI already
    finished green it calls publish.yml immediately; otherwise it defers to
    publish.yml's workflow_run trigger."""
    release_please = next(wf for wf in _WORKFLOWS if wf.name == "release-please.yml")
    step = next(
        step
        for step in _steps(_jobs(release_please)["release-please"])
        if step.get("id") == "check-ci"
    )
    script = str(step.get("run", ""))
    assert "sleep " not in script and "while " not in script, script

    sha = "a" * 40
    runs_json = json.dumps(
        {
            "workflow_runs": [
                {
                    "id": 91,
                    "head_sha": sha,
                    "event": "push",
                    "status": ci_status,
                    "conclusion": ci_conclusion,
                    "created_at": "2026-01-01T00:00:00Z",
                }
            ]
        }
    )
    gh_output = tmp_path / "github_output.txt"
    gh_output.write_text("", encoding="utf-8")
    gh_stub = 'gh() { printf "%s" "${GH_RUNS_JSON}"; }\n'
    proc = subprocess.run(  # noqa: S603  # Why: execute reviewed workflow shell with a fixed gh double.
        ["bash", "-c", gh_stub + script],  # noqa: S607  # Why: bash from PATH.
        env={
            **os.environ,
            "GITHUB_OUTPUT": str(gh_output),
            "GH_REPO": "owner/repo",
            "COMMIT_SHA": sha,
            "GH_RUNS_JSON": runs_json,
        },
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    outputs = dict(
        line.split("=", 1)
        for line in gh_output.read_text(encoding="utf-8").splitlines()
        if "=" in line
    )
    assert outputs.get("ci_already_green") == want_already_green, outputs


# --- one uv across CI and the images ------------------------------------------------------------


def test_ci_and_the_images_pin_the_same_uv_release() -> None:
    """The uv the release path resolves with must be the uv the images build with.

    A floating `astral-sh/setup-uv` installs whatever uv is newest at run time,
    while the production Dockerfile, the shipped example image and the compose
    admin service pin `0.13.10`. A resolution difference between those two
    clients is invisible until a lock or a flag is interpreted differently, and
    the job that would notice is on the release path. Both sides are read here,
    in one place, so a bump has to move all of them together.
    """
    action = _ACTION_DIR / "setup-uv-env" / "action.yml"
    install = next(
        step
        for step in _steps(cast(_YamlMap, _load_yaml(action).get("runs") or {}))
        if "astral-sh/setup-uv" in str(step.get("uses", ""))
    )
    assert re.search(r"@[0-9a-f]{40}$", str(install.get("uses", ""))), (
        "setup-uv itself must be pinned by commit: pinning only the uv binary "
        "still lets a mutable action tag replace the installer"
    )
    pinned = str(cast(_YamlMap, install.get("with") or {}).get("version", ""))
    assert re.fullmatch(r"\d+\.\d+\.\d+", pinned), (
        "the shared setup action must pin a uv release through `version:`; without it "
        f"setup-uv installs the newest release at run time (got {pinned!r})"
    )

    version_claim = re.compile(r"(?:astral-sh/uv:|uv==)\s*(\d+\.\d+\.\d+)")
    claimed: dict[str, set[str]] = {}
    for relative in ("Dockerfile", "examples/Dockerfile", "docker-compose.yml"):
        text = (_REPO_ROOT / relative).read_text(encoding="utf-8")
        found = set(version_claim.findall(text))
        assert found, f"{relative} no longer pins a uv release this guard can read"
        claimed[relative] = found
    mismatched = {
        relative: sorted(versions) for relative, versions in claimed.items() if versions != {pinned}
    }
    assert not mismatched, (
        f"CI's uv ({pinned}) and the images disagree, so the release path and the shipped "
        f"image build with different clients: {mismatched}"
    )
