"""Behavioural tests for ``benchmarks/example_image_spec.py``.

Verifies both the staging-context contract (``.dockerignore`` exclusions and
bounded sibling retention under the context cache root) and the built
container's runtime contract against Docker: Python 3.14 system interpreter,
non-root ``taskq`` user (uid/gid 1000), required runtime imports, excluded dev
dependencies, and removed ``pip`` installer.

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
from benchmarks.example_image_spec import (
    IMAGE_REPOSITORY,
    MAX_RETAINED_CONTEXTS,
    example_image_spec,
    stage_context,
    stale_staged_contexts,
)
from containerspec import DockerTarget

from taskq.testing._shared_containers import skip_test_without_docker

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

for mod in ("taskq", "fastapi", "redis"):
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
    for name in (".shipwright", ".hypothesis", ".github", ".measurements")
    if Path("/app", name).exists()
]

print(
    json.dumps(
        {
            "version": list(sys.version_info[:2]),
            "real_executable": sys_python,
            "uid": os.getuid(),
            "gid": os.getgid(),
            "user": pwd.getpwuid(os.getuid()).pw_name,
            "pytest_present": importlib.util.find_spec("pytest") is not None,
            "venv_pip_present": importlib.util.find_spec("pip") is not None,
            "system_pip_absent": sys_pip_check.stdout.strip() == "True",
            "pip_on_path": shutil.which("pip") is not None or shutil.which("pip3") is not None,
            "excluded_present": excluded_present,
        }
    )
)
"""


def _remove_image_best_effort(tag: str) -> None:
    """Remove a test-built image tag without failing teardown on Docker errors."""
    import docker
    from docker.errors import DockerException

    try:
        docker.from_env().images.remove(tag)
    except DockerException as exc:
        print(f"[TaskQ] event=example-image-spec-removal-failed tag={tag} error={exc!r}")


def test_stale_staged_contexts_keeps_active_and_newest_siblings_only() -> None:
    """Retention keeps the active digest plus the newest siblings up to the cap
    and ignores non-digest names."""
    entries = [
        ("0000000000000001", 10.0),
        ("0000000000000002", 20.0),
        ("0000000000000003", 30.0),
        ("0000000000000004", 40.0),
        ("0000000000000005", 50.0),
        ("taskq-example-ctx-active", 1.0),
        ("unrelated-note", 2.0),
    ]
    pruned = stale_staged_contexts(
        entries,
        keep_digest="0000000000000001",
        max_retained=3,
    )
    assert pruned == ["0000000000000003", "0000000000000002"]


def test_stage_context_excludes_scratch_dirs_and_bounds_cache(tmp_path: Path) -> None:
    """Ignored local directories neither enter the staged context nor change
    its digest, and stale sibling digest directories are pruned to the cap."""
    repo = tmp_path / "repo"
    repo.mkdir()
    shutil.copy2(_REPO_ROOT / ".dockerignore", repo / ".dockerignore")
    (repo / "pyproject.toml").write_text('[project]\nname = "demo"\n', encoding="utf-8")

    for ignored_dir in (".shipwright", ".hypothesis", ".github", ".measurements"):
        target_dir = repo / ignored_dir
        target_dir.mkdir()
        (target_dir / "artifact.txt").write_text("initial", encoding="utf-8")

    cache_root = tmp_path / "cache"
    example_cache = cache_root / "example"
    example_cache.mkdir(parents=True)

    # Pre-populate stale sibling digest directories and unrelated entries.
    stale_digests = [f"{i:016x}" for i in range(1, 6)]
    for idx, digest_name in enumerate(stale_digests):
        sibling = example_cache / digest_name
        sibling.mkdir()
        (sibling / "marker").write_text(digest_name, encoding="utf-8")
        mtime = 1_700_000_000.0 + idx * 100.0
        os.utime(sibling, (mtime, mtime))

    unrelated_file = example_cache / "keep-me.txt"
    unrelated_file.write_text("preserve", encoding="utf-8")
    in_flight_scratch = example_cache / "taskq-example-ctx-inflight"
    in_flight_scratch.mkdir()

    staged_first = stage_context(repo_root=repo, cache_root=cache_root)
    assert (staged_first / "pyproject.toml").is_file()
    for ignored_dir in (".shipwright", ".hypothesis", ".github", ".measurements"):
        assert not (staged_first / ignored_dir).exists(), ignored_dir

    # Mutating ignored scratch state must keep the staged digest path unchanged.
    (repo / ".shipwright" / "artifact.txt").write_text("updated-bytes", encoding="utf-8")
    staged_second = stage_context(repo_root=repo, cache_root=cache_root)
    assert staged_second == staged_first

    # Stale siblings beyond MAX_RETAINED_CONTEXTS are pruned; unrelated entries stay.
    remaining_digests = sorted(
        p.name for p in example_cache.iterdir() if p.is_dir() and len(p.name) == 16
    )
    assert len(remaining_digests) == MAX_RETAINED_CONTEXTS
    assert staged_first.name in remaining_digests
    for newest_kept in stale_digests[-(MAX_RETAINED_CONTEXTS - 1) :]:
        assert newest_kept in remaining_digests
    for oldest_pruned in stale_digests[: -(MAX_RETAINED_CONTEXTS - 1)]:
        assert not (example_cache / oldest_pruned).exists()
    assert unrelated_file.is_file()
    assert in_flight_scratch.is_dir()


def test_example_image_spec_runtime_contract() -> None:
    """Building ``example_image_spec()`` yields a non-root Python 3.14 image
    with the required runtime extras, no dev dependencies, and no pip."""
    skip_test_without_docker()
    docker_bin = shutil.which("docker")
    assert docker_bin is not None, "docker CLI not found on PATH"

    target_repo = f"{IMAGE_REPOSITORY}-e2e-r{os.getpid()}"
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
        assert report["pytest_present"] is False, report
        assert report["venv_pip_present"] is False, report
        assert report["system_pip_absent"] is True, report
        assert report["pip_on_path"] is False, report
        assert report["excluded_present"] == [], report
    finally:
        _remove_image_best_effort(built.tag)
