"""Docker runtime contract test for ``benchmarks/example_image_spec.py``.

Verifies the built container's runtime contract against Docker: Python 3.14
system interpreter, hardened non-root ``taskq`` user (uid/gid 1000, ``/app``
home, ``/usr/sbin/nologin`` shell), required runtime
imports, excluded dev dependencies, removed ``pip`` installer, and excluded
local paths.

Hermetic tests for the spec's content hash, tag stability, and
``.dockerignore`` filtering live in ``tests/test_example_image_spec.py`` so
they run in ordinary unit suites without Docker.

Requests none of the shared e2e Postgres/Dragonfly/worker fixtures, so the
autouse ``clean_e2e_state`` guard in ``tests/e2e/conftest.py`` early-yields
without booting any service container.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from benchmarks.example_image_spec import example_image_spec

from taskq.testing._shared_containers import skip_test_without_docker

from ._image_hygiene import example_e2e_image_target, remove_e2e_image, sweep_stale_e2e_images

pytestmark = [pytest.mark.e2e, pytest.mark.timeout(900)]

_REPO_ROOT = Path(__file__).resolve().parents[2]

_CONTAINER_INSPECT_SCRIPT = """
import importlib
import importlib.util
import json
import os
import pwd
import shutil
import subprocess
import sys
from pathlib import Path

for mod in (
    "taskq",
    "fastapi",
    "python_multipart",
    "redis",
    "examples.worker",
    "examples.app",
    "examples.admin_app",
    "examples.fastapi_app.main",
):
    importlib.import_module(mod)

sys_python = os.path.realpath(sys.executable)
sys_pip_check = subprocess.run(
    [sys_python, "-c", "import importlib.util; print(importlib.util.find_spec('pip') is None)"],
    capture_output=True,
    text=True,
    check=True,
)

excluded_present = [
    name
    for name in (
        ".shipwright",
        ".hypothesis",
        ".github",
        ".measurements",
        ".worktrees",
        "vendor",
        "dist-e2e-wheels",
        ".coverage",
    )
    if Path("/app", name).exists()
]

pw_record = pwd.getpwuid(os.getuid())

print(
    json.dumps(
        {
            "version": list(sys.version_info[:2]),
            "real_executable": sys_python,
            "uid": os.getuid(),
            "gid": os.getgid(),
            "user": pw_record.pw_name,
            "pw_dir": pw_record.pw_dir,
            "pw_shell": pw_record.pw_shell,
            "pytest_present": importlib.util.find_spec("pytest") is not None,
            "venv_pip_present": importlib.util.find_spec("pip") is not None,
            "system_pip_absent": sys_pip_check.stdout.strip() == "True",
            "pip_on_path": shutil.which("pip") is not None or shutil.which("pip3") is not None,
            "uvicorn_on_path": shutil.which("uvicorn") is not None,
            "python_multipart_present": importlib.util.find_spec("python_multipart") is not None
            or importlib.util.find_spec("multipart") is not None,
            "excluded_present": excluded_present,
        }
    )
)
"""


def test_example_image_spec_runtime_contract() -> None:
    """Building ``example_image_spec()`` yields a non-root Python 3.14 image
    with the required runtime extras, no dev dependencies, and no pip."""
    skip_test_without_docker()
    docker_bin = shutil.which("docker")
    assert docker_bin is not None, "docker CLI not found on PATH"

    sweep_stale_e2e_images()
    from containerspec import DockerTarget

    target_repo = example_e2e_image_target(os.getpid())
    built = asyncio.run(example_image_spec(_REPO_ROOT).build(DockerTarget(target_repo)))
    try:
        proc = subprocess.run(  # noqa: S603  # Why: fixed argv invoking resolved docker binary on this test's built image; no untrusted input.
            [
                docker_bin,
                "run",
                "--rm",
                "--network",
                "none",
                built.tag,
                "uv",
                "run",
                "--no-sync",
                "python",
                "-c",
                _CONTAINER_INSPECT_SCRIPT,
            ],
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        assert proc.returncode == 0, (
            f"container runtime check failed (rc={proc.returncode}):\n"
            f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )
        report = json.loads(proc.stdout)
        assert report["version"] == [3, 14], report
        assert report["real_executable"].startswith("/usr/local/bin/python3.14"), report
        assert report["uid"] == 1000, report
        assert report["gid"] == 1000, report
        assert report["user"] == "taskq", report
        assert report["pw_dir"] == "/app", report
        assert report["pw_shell"] == "/usr/sbin/nologin", report
        assert report["pytest_present"] is False, report
        assert report["venv_pip_present"] is False, report
        assert report["system_pip_absent"] is True, report
        assert report["pip_on_path"] is False, report
        assert report["uvicorn_on_path"] is True, report
        assert report["python_multipart_present"] is True, report
        assert report["excluded_present"] == [], report
    finally:
        remove_e2e_image(built.tag)
