"""The pytest plugin wiring the collection-time guarantees rest on.

These properties are invisible to an in-process test and must be driven through
the installed pytest/xdist:

* ``pytest_collection_modifyitems`` puts every item of a grouped module on one
  xdist worker - from an explicit ``xdist_group`` marker, from the per-module
  group it injects, and across modules that share a group name. Which worker
  runs which item is the only place that shows; the marker text does not.
  A child session is the only place that scheduling is observable.
* ``tests/test_index_audit.py`` must collect in the environment the non-fastapi
  extras lanes have (``taskq[fastapi]`` absent), keep its core PostgreSQL index
  pins collected, and isolate only the admin triage plan pins under the
  ``fastapi`` marker.
* The project's xdist configuration refuses to replace a crashed worker and
  retry its test, which would hide a hard crash behind a later green run.

Child processes isolate optional imports and make xdist's real scheduling and
crash handling observable rather than trusting the configuration text.
"""

import json
import os
import subprocess
import sys
import textwrap
from pathlib import Path
from typing import cast

_REPO_ROOT = Path(__file__).resolve().parent.parent


def _child_env(**overrides: str) -> dict[str, str]:
    """The environment for a child pytest, minus the parent's ``PYTEST_ADDOPTS``.

    The parent invocation's own flags (``-n 4``, marker selectors, coverage)
    would otherwise reach the child and change what it proves.
    """
    env = os.environ.copy()
    env["PYTEST_ADDOPTS"] = ""
    env.update(overrides)
    return env


def test_xdist_group_marker_preserves_single_worker_affinity(tmp_path: Path) -> None:
    """Explicit and injected groups share a worker, including across modules.

    Two workers, six parametrized node IDs per module and a brief occupied interval
    per case make ordinary load balancing observable: an ungrouped module's items are
    handed out one at a time and land on both workers (measured 4/2 for six
    items). The injected module gets its group only from the real
    :func:`tests.conftest.pytest_collection_modifyitems`, imported into a child
    conftest - drop that import and those items split exactly that way. The
    cross-module pair declares one explicit group, as the LISTEN channels'
    ``listen`` group does, so a per-module default replacing it would split the
    pair across workers.
    """
    worker_log = tmp_path / "workers.txt"
    (tmp_path / "conftest.py").write_text(
        textwrap.dedent(
            """
            import sys

            sys.path.insert(0, __REPO_ROOT__)

            from tests.conftest import pytest_collection_modifyitems  # noqa: F401
            """
        ).replace("__REPO_ROOT__", repr(str(_REPO_ROOT))),
        encoding="utf-8",
    )
    module_source = textwrap.dedent(
        """
        import os
        import time
        from pathlib import Path

        import pytest

        __GROUP_DECLARATION__

        @pytest.mark.parametrize("case", range(6))
        def test_grouped(case: int) -> None:
            # Keep each case occupied briefly: an ungrouped module's items then
            # demonstrably spread over both free workers instead of racing to
            # one. This shapes the scheduler's decision rather than waiting for
            # a condition.
            time.sleep(0.02)
            worker = os.environ["PYTEST_XDIST_WORKER"]
            with Path(os.environ["TASKQ_TEST_XDIST_GROUP_LOG"]).open(
                "a", encoding="utf-8"
            ) as stream:
                stream.write(f"{worker}:{Path(__file__).stem}:{case}\\n")
        """
    )
    declarations = {
        "test_marker_grouped.py": 'pytestmark = pytest.mark.xdist_group("marker_group")',
        "test_injected_grouped.py": "pytestmark = pytest.mark.integration",
        "test_cross_module_a.py": (
            'pytestmark = [pytest.mark.integration, pytest.mark.xdist_group("cross_module")]'
        ),
        "test_cross_module_b.py": (
            'pytestmark = [pytest.mark.integration, pytest.mark.xdist_group("cross_module")]'
        ),
    }
    for name, declaration in declarations.items():
        (tmp_path / name).write_text(
            module_source.replace("__GROUP_DECLARATION__", declaration), encoding="utf-8"
        )

    result = subprocess.run(  # noqa: S603  # Why: fixed interpreter and flags over a test-owned temp directory; no shell or untrusted input.
        [
            sys.executable,
            "-m",
            "pytest",
            *(str(tmp_path / name) for name in declarations),
            "-n",
            "2",
            "--dist=loadgroup",
            "-p",
            "no:cacheprovider",
            "-p",
            "no:randomly",
            "-q",
            "--no-header",
        ],
        cwd=tmp_path,
        env=_child_env(TASKQ_TEST_XDIST_GROUP_LOG=str(worker_log)),
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, (
        f"nested pytest exited {result.returncode}\n"
        f"--- stdout ---\n{result.stdout}\n--- stderr ---\n{result.stderr}"
    )
    records = worker_log.read_text(encoding="utf-8").splitlines()
    assert len(records) == 6 * len(declarations), records
    workers_by_module: dict[str, set[str]] = {}
    for record in records:
        worker, module, _case = record.split(":")
        workers_by_module.setdefault(module, set()).add(worker)
    split = {
        module: sorted(workers) for module, workers in workers_by_module.items() if len(workers) > 1
    }
    assert not split, f"one xdist group was split across workers: {split} ({records})"
    assert workers_by_module["test_cross_module_a"] == workers_by_module["test_cross_module_b"], (
        f"modules sharing an explicit group must share a worker: {records}"
    )


def test_crashed_xdist_worker_fails_without_retrying_its_test(tmp_path: Path) -> None:
    """A hard worker exit fails the run instead of being hidden by a retry."""
    attempts = tmp_path / "attempts.txt"
    (tmp_path / "test_worker_crash.py").write_text(
        textwrap.dedent(
            """
            import os
            from pathlib import Path

            def test_worker_crash() -> None:
                with Path(os.environ["TASKQ_TEST_CRASH_ATTEMPTS"]).open(
                    "a", encoding="utf-8"
                ) as stream:
                    stream.write("attempt\\n")
                os._exit(1)
            """
        ),
        encoding="utf-8",
    )

    result = subprocess.run(  # noqa: S603  # Why: fixed interpreter and flags over a test-owned temp directory; no shell or untrusted input.
        [
            sys.executable,
            "-m",
            "pytest",
            str(tmp_path / "test_worker_crash.py"),
            "-c",
            str(_REPO_ROOT / "pyproject.toml"),
            f"--confcutdir={tmp_path}",
            "-n",
            "2",
            "-p",
            "no:cacheprovider",
            "-p",
            "no:randomly",
            "-q",
            "--no-header",
        ],
        cwd=tmp_path,
        env=_child_env(TASKQ_TEST_CRASH_ATTEMPTS=str(attempts)),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )

    output = result.stdout + result.stderr
    assert result.returncode != 0, f"a crashed xdist worker produced a green run:\n{output}"
    assert attempts.read_text(encoding="utf-8").splitlines() == ["attempt"], (
        f"the crashing test was retried on a replacement worker:\n{output}"
    )


def test_worker_reports_reach_the_controller(tmp_path: Path) -> None:
    """Skip and blocked-network reports from an xdist worker reach the controller.

    The worker and controller are separate processes, so this exercises the real
    workeroutput serialization rather than assuming tuple shapes survive it.
    """
    (tmp_path / "conftest.py").write_text(
        textwrap.dedent(
            """
            import importlib.util
            import sys

            spec = importlib.util.spec_from_file_location(
                "taskq_root_pytest_plugin", __REPO_ROOT__ + "/conftest.py"
            )
            root = importlib.util.module_from_spec(spec)
            sys.modules[spec.name] = root
            spec.loader.exec_module(root)
            globals()["_no_outbound_network"] = root._no_outbound_network
            for name in (
                "pytest_addoption",
                "pytest_configure",
                "pytest_sessionfinish",
                "pytest_testnodedown",
                "pytest_terminal_summary",
            ):
                globals()[name] = getattr(root, name)
            """
        ).replace("__REPO_ROOT__", repr(str(_REPO_ROOT))),
        encoding="utf-8",
    )
    (tmp_path / "test_worker_reports.py").write_text(
        "import socket\n"
        "import pytest\n"
        "from taskq_root_pytest_plugin import OutboundNetworkBlockedError\n\n"
        "def test_worker_skip():\n"
        "    pytest.skip('deliberate worker skip')\n\n"
        "def test_blocked_public_connection():\n"
        "    with socket.socket() as sock, pytest.raises(OutboundNetworkBlockedError):\n"
        "        sock.settimeout(2)\n"
        "        sock.connect(('8.8.8.8', 80))\n",
        encoding="utf-8",
    )

    result = subprocess.run(  # noqa: S603  # Why: fixed interpreter and pytest flags over a test-owned temp directory; no shell or untrusted input.
        [
            sys.executable,
            "-m",
            "pytest",
            str(tmp_path / "test_worker_reports.py"),
            "-n",
            "1",
            "--fail-on-skip",
            "-p",
            "no:cacheprovider",
            "-p",
            "no:randomly",
            "-q",
            "--no-header",
        ],
        cwd=tmp_path,
        env=_child_env(),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )

    output = result.stdout + result.stderr
    assert result.returncode == 1, (
        "a worker skip did not fail the controller: the forwarded skip report was "
        f"lost or ignored\n{output}"
    )
    assert "test_worker_skip" in output, output
    assert "fail-on-skip: skipped evidence refused" in output, output
    assert "outbound connections blocked" in output, output
    assert "8.8.8.8" in output, output


#: The import roots the taskq[fastapi] extra installs (python-multipart ships
#: both of its names), so the child below collects in the environment the
#: non-fastapi extras CI lanes have.
_FASTAPI_EXTRA_ROOT_PACKAGES = frozenset(
    {
        "fastapi",
        "humanize",
        "jinja2",
        "multipart",
        "python_multipart",
        "sse_starlette",
        "starlette",
        "uvicorn",
    }
)

_COLLECT_WITHOUT_FASTAPI_DRIVER = textwrap.dedent(
    """
    import importlib.abc
    import json
    import sys

    import pytest

    BLOCKED = frozenset(__BLOCKED__)


    class _HideOptionalPackages(importlib.abc.MetaPathFinder):
        def __init__(self, inner):
            self._inner = inner

        def find_spec(self, fullname, path=None, target=None):
            if fullname.partition(".")[0] in BLOCKED:
                return None
            return self._inner.find_spec(fullname, path, target)

        def __getattr__(self, name):
            return getattr(self._inner, name)


    for module_name in list(sys.modules):
        if module_name.partition(".")[0] in BLOCKED:
            sys.modules.pop(module_name, None)
    sys.meta_path[:] = [_HideOptionalPackages(finder) for finder in sys.meta_path]


    class _Recorder:
        def __init__(self):
            self.node_ids = []

        def pytest_collection_finish(self, session):
            self.node_ids = [item.nodeid for item in session.items]


    def _collect(*selection):
        recorder = _Recorder()
        code = pytest.main(
            [
                "--collect-only",
                "-q",
                "-p",
                "no:cacheprovider",
                "-p",
                "no:randomly",
                *selection,
            ],
            plugins=[recorder],
        )
        if code != 0:
            raise SystemExit(code)
        return recorder.node_ids


    modules = sys.argv[1:]
    print(
        "COLLECTED "
        + json.dumps(
            {
                "full": _collect(*modules),
                "fastapi": _collect(*modules, "-m", "fastapi"),
            }
        )
    )
    """
).replace("__BLOCKED__", repr(sorted(_FASTAPI_EXTRA_ROOT_PACKAGES)))

_EXPECTED_CORE_PINS = frozenset(
    {
        "test_audit_indexes_exist_and_valid",
        "test_sweep_1_arms_and_deferral_grant_are_index_bounded",
        "test_cron_due_tick_is_index_bounded_without_sort",
        "test_archive_candidate_drained_steady_state_is_index_bounded",
        "test_move_queue_drain_batch_bounds_cost_on_actor_and_queue_together",
    }
)

_EXPECTED_ADMIN_TRIAGE_PINS = frozenset(
    {
        "test_live_jobs_error_class_filter_rides_the_triage_index",
        "test_archived_jobs_error_class_filter_rides_the_triage_index_without_sort",
        "test_worker_recent_attempts_ride_the_worker_started_index",
        "test_history_error_class_first_and_cursor_pages_ride_seam_indexes",
        "test_error_class_facet_rides_the_error_class_leading_partial_indexes",
    }
)


def _module_node_ids(collected: list[str], module_path: str) -> set[str]:
    """The collected node IDs that belong to *module_path*."""
    prefix = f"{module_path}::"
    return {node_id for node_id in collected if node_id.startswith(prefix)}


def _driver_payload(stdout: str) -> dict[str, list[str]]:
    """The child driver's collected-ID report, read from its marker line."""
    line = next(line for line in reversed(stdout.splitlines()) if line.startswith("COLLECTED "))
    return cast("dict[str, list[str]]", json.loads(line.removeprefix("COLLECTED ")))


def test_index_audit_collects_core_pins_without_fastapi_extra() -> None:
    """``tests/test_index_audit.py`` must collect cleanly when ``taskq[fastapi]``
    is absent (mirroring the non-fastapi extras CI lanes), keep every core
    PostgreSQL index pin collected, and isolate only the admin triage plan
    pins under the ``fastapi`` marker."""
    module_path = "tests/test_index_audit.py"
    result = subprocess.run(  # noqa: S603  # Why: fixed interpreter, static driver script, and a literal module path; no shell or untrusted input.
        [sys.executable, "-c", _COLLECT_WITHOUT_FASTAPI_DRIVER, module_path],
        cwd=_REPO_ROOT,
        env=_child_env(),
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, (
        f"collecting {module_path} without taskq[fastapi] exited {result.returncode}\n"
        f"--- stdout ---\n{result.stdout}\n--- stderr ---\n{result.stderr}"
    )
    collected = _driver_payload(result.stdout)

    full = _module_node_ids(collected["full"], module_path)
    missing_core = {f"{module_path}::{name}" for name in _EXPECTED_CORE_PINS} - full
    assert not missing_core, (
        f"core index-audit pins were skipped or missing without taskq[fastapi]: "
        f"{sorted(missing_core)}"
    )

    marked = _module_node_ids(collected["fastapi"], module_path)
    expected_marked = {f"{module_path}::{name}" for name in _EXPECTED_ADMIN_TRIAGE_PINS}
    assert marked == expected_marked, (
        f"only the admin triage plan pins should carry @pytest.mark.fastapi; got {sorted(marked)}"
    )
