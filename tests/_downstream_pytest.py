"""Run a published documentation recipe as an isolated downstream pytest project.

The Testing guide publishes complete ``conftest.py`` files and test modules.
Verifying them by importing the code would not prove what a consumer gets: the
repo's own ``tests/conftest.py`` would satisfy fixtures the published project
never defines, and pytest's ``addopts``/xdist settings would hide a project
that cannot stand on its own.

These helpers write the project into a temporary directory and run it in a
separate pytest process with ``--confcutdir`` rooted there, so only the
published files participate. Success is read from the child's JUnit report,
not its exit code alone: a session whose async tests never ran (no
pytest-asyncio) exits 0 with zero tests, which would let a broken recipe look
green.
"""

from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path
from xml.etree import ElementTree

#: A subprocess does not inherit pytest's ``pythonpath`` setting. Put this
#: checkout first so a shared environment cannot certify another worktree.
_REPO_SRC = Path(__file__).resolve().parents[1] / "src"

#: The downstream projects are separate pytest processes; bound each one below
#: the suite-wide ``--timeout=300`` so a wedged build fails here with this
#: harness's message and the child's captured output, not the plugin's.
DOWNSTREAM_RUN_TIMEOUT_SECS = 240

#: JUnit report each downstream session writes, so the caller can prove how
#: many tests actually ran instead of trusting an exit code alone.
DOWNSTREAM_REPORT_NAME = "downstream-report.xml"

DOWNSTREAM_PYTEST_INI = """\
[pytest]
asyncio_mode = auto
asyncio_default_fixture_loop_scope = module
asyncio_default_test_loop_scope = module
"""


def inherited_environment() -> dict[str, str]:
    """The current process environment without pytest's own variables.

    A downstream project must stand on the composition it documents; inherited
    ``PYTEST_*`` variables (the xdist worker id, addopts state, the current
    test) would let this suite's own configuration reach a project that never
    declares it. This checkout's ``src`` is then pinned ahead of any ambient
    ``PYTHONPATH`` entries for the same isolation reason.
    """
    env = {name: value for name, value in os.environ.items() if not name.startswith("PYTEST_")}
    source = os.fspath(_REPO_SRC)
    pythonpath = [part for part in env.get("PYTHONPATH", "").split(os.pathsep) if part]
    env["PYTHONPATH"] = os.pathsep.join([source, *(part for part in pythonpath if part != source)])
    return env


def write_downstream_project(root: Path, files: Mapping[str, str]) -> None:
    """Write a downstream pytest project exactly as the guide publishes it."""
    for name, content in files.items():
        (root / name).write_text(content, encoding="utf-8")


def run_downstream_pytest(
    root: Path, env: dict[str, str], *extra_args: str
) -> subprocess.CompletedProcess[str]:
    """Run the project rooted at *root* in its own pytest process."""
    return subprocess.run(  # noqa: S603  # Why: fixed interpreter and pytest entry point, test-owned paths; no shell.
        [
            sys.executable,
            "-m",
            "pytest",
            str(root),
            "-c",
            str(root / "pytest.ini"),
            f"--confcutdir={root}",
            f"--junitxml={root / DOWNSTREAM_REPORT_NAME}",
            "-p",
            "no:cacheprovider",
            "-q",
            *extra_args,
        ],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
        timeout=DOWNSTREAM_RUN_TIMEOUT_SECS,
        check=False,
    )


def junit_totals(report: Path) -> dict[str, int]:
    """Test/failure/error/skip totals from the downstream pytest report."""
    attributes = ("tests", "failures", "errors", "skipped")
    root = ElementTree.parse(report).getroot()  # noqa: S314  # Why: the report is written by this test's own pytest subprocess into tmp_path, not untrusted input.
    suites = [root] if root.tag == "testsuite" else root.findall("testsuite")
    return {
        attribute: sum(int(suite.get(attribute, "0")) for suite in suites)
        for attribute in attributes
    }


def assert_downstream_session(
    root: Path, env: dict[str, str], pytest_args: tuple[str, ...], *, expected_tests: int
) -> None:
    """Run one downstream project and prove its tests really executed."""
    try:
        result = run_downstream_pytest(root, env, *pytest_args)
    except subprocess.TimeoutExpired as exc:
        captured = "\n".join(part for part in (exc.stdout, exc.stderr) if isinstance(part, str))
        raise AssertionError(
            f"the downstream pytest session did not finish within "
            f"{DOWNSTREAM_RUN_TIMEOUT_SECS}s:\n{captured}"
        ) from exc
    assert result.returncode == 0, (
        f"the downstream session failed (exit {result.returncode}):\n"
        f"--- stdout ---\n{result.stdout}\n--- stderr ---\n{result.stderr}"
    )
    # An exit code alone would also accept a session that skipped every async
    # test (a missing pytest-asyncio leaves async defs unexecuted), and the
    # caller's behavioural assertions would then pass on an unexercised
    # recipe. The runner's own report pins how many tests ran.
    report = root / DOWNSTREAM_REPORT_NAME
    assert report.exists(), (
        f"the downstream session wrote no JUnit report at {report}; --- stdout ---\n{result.stdout}"
    )
    totals = junit_totals(report)
    assert totals == {
        "tests": expected_tests,
        "failures": 0,
        "errors": 0,
        "skipped": 0,
    }, (
        f"the downstream session must run {expected_tests} real tests: {totals}; "
        f"--- stdout ---\n{result.stdout}"
    )
