"""Unit tests for the e2e tier's image-hygiene rules (no Docker needed).

The Docker I/O wrappers in :mod:`tests.e2e._image_hygiene` are exercised by
every e2e session (the image sweep runs at ``e2e_network`` setup, the teardown
by ``e2e_worker_image`` and ``test_example_image_spec``); these tests pin the
keep/remove decisions and resource lifetimes those wrappers rely on - the same
split ``tests/test_shared_containers.py`` applies to
``taskq.testing._shared_containers``. The legacy wheel-scratch decision is
consulted only by the manual ``make clean-e2e`` path.

This module requests none of the shared infra fixtures, so the autouse
``clean_e2e_state`` guard in the e2e conftest early-yields without booting
any container.
"""

from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import Callable, Generator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Protocol, cast

import pytest

from taskq.testing._shared_containers import _REPO_OWNED_IMAGE_PREFIXES, SWEEP_AGE_LIMIT
from tests._ns_patch import patch_ns

from ._image_hygiene import (
    E2E_IMAGE_PREFIXES,
    EXAMPLE_E2E_IMAGE_PREFIX,
    WORKER_IMAGE_PREFIX,
    example_e2e_image_target,
    remove_e2e_image,
    should_remove_legacy_wheel_scratch_dir,
    should_sweep_stale_e2e_image,
    worker_image_target,
)
from ._types import BuiltImage

pytestmark = [pytest.mark.e2e]

# Fixed clock: the decisions are pure functions of (repository/name, created,
# now), so a frozen now makes every age assertion exact.
_NOW = datetime(2026, 9, 3, 12, 0, 0, tzinfo=UTC)
_FRESH = timedelta(seconds=30)
_PAST_LIMIT = SWEEP_AGE_LIMIT + timedelta(hours=1)


class _FixtureWithWrapped(Protocol):
    __wrapped__: Callable[[], Generator[BuiltImage, None, None]]


def _dead_pid() -> int:
    """A pid that provably does not exist: spawn a trivial child and reap it
    (mirrors ``tests/test_shared_containers.py``'s helper)."""
    proc = subprocess.Popen(  # Why: fixed argv, project interpreter; spawns a provably-dead pid for liveness tests.
        [sys.executable, "-c", "pass"]
    )
    proc.wait(timeout=10)
    return proc.pid


def test_e2e_image_targets_keep_the_shared_sweep_prefixes() -> None:
    """Both pid-owned repository shapes MUST start with a prefix registered in
    ``taskq.testing._shared_containers._REPO_OWNED_IMAGE_PREFIXES`` so leftover
    containers stay sweepable alongside the image sweep and ``make clean-e2e``."""
    pid = os.getpid()
    assert set(E2E_IMAGE_PREFIXES) <= set(_REPO_OWNED_IMAGE_PREFIXES)
    for target, prefix in (
        (worker_image_target(pid), WORKER_IMAGE_PREFIX),
        (example_e2e_image_target(pid), EXAMPLE_E2E_IMAGE_PREFIX),
    ):
        assert target.startswith(prefix)
        assert target.startswith(_REPO_OWNED_IMAGE_PREFIXES)
        assert target.endswith(f"-r{pid}")
        # Valid Docker repository: no tag colon, no path separators.
        assert "/" not in target and ":" not in target


@pytest.mark.parametrize("target_fn", [worker_image_target, example_e2e_image_target])
def test_pid_owned_image_sweeps_iff_owner_dead(target_fn: Callable[[int], str]) -> None:
    """Dead owner pid -> remove; live owner pid -> keep. The pid suffix is the
    whole owner identity (the image twin of the stale-network sweep rule)."""
    dead = target_fn(_dead_pid())
    live = target_fn(os.getpid())
    assert should_sweep_stale_e2e_image(repository=dead, created=_NOW - _FRESH, now=_NOW) is True
    assert should_sweep_stale_e2e_image(repository=live, created=_NOW - _FRESH, now=_NOW) is False


@pytest.mark.parametrize("target_fn", [worker_image_target, example_e2e_image_target])
def test_pid_owned_image_age_backstop_beats_recycled_pid(
    target_fn: Callable[[int], str],
) -> None:
    """Over the 24 h age limit a pid-owned image is swept even if its pid
    number now belongs to an unrelated live process - pid recycling must not
    shield a stray forever (same backstop the container sweep carries)."""
    live_owner = target_fn(os.getpid())
    assert (
        should_sweep_stale_e2e_image(repository=live_owner, created=_NOW - _PAST_LIMIT, now=_NOW)
        is True
    )


def test_legacy_and_foreign_repositories_are_never_auto_swept() -> None:
    """The automatic sweep never touches legacy exact-name worker images (a
    concurrent checkout running pre-ownership code can still build into that
    name - ``make clean-e2e`` owns them), operator ``taskq-example`` tags, or
    any unrecognized name shape."""
    repositories = [
        WORKER_IMAGE_PREFIX,  # legacy, pre-pid-ownership
        EXAMPLE_E2E_IMAGE_PREFIX,  # missing pid suffix
        f"{WORKER_IMAGE_PREFIX}-r12x",  # suffix is not a pid
        f"{EXAMPLE_E2E_IMAGE_PREFIX}-r12x",  # suffix is not a pid
        f"{WORKER_IMAGE_PREFIX}-worker",  # other shape, still prefixed
        "taskq-example",  # operator compose image, never e2e-owned
        f"taskq-example-r{_dead_pid()}",  # missing -e2e segment
        "postgres",
        "",
    ]
    for repository in repositories:
        assert (
            should_sweep_stale_e2e_image(
                repository=repository, created=_NOW - _PAST_LIMIT, now=_NOW
            )
            is False
        ), repository


def test_legacy_wheel_scratch_dir_is_removed_for_a_dead_owner_or_past_the_age_limit() -> None:
    """``dist-e2e-<pid>`` scratch dirs follow the pid-owner rule, with the
    age backstop; the legacy wheel cache dir and any other name are not
    scratch dirs. Only ``make clean-e2e`` consults this."""
    dead = f"dist-e2e-{_dead_pid()}"
    live = f"dist-e2e-{os.getpid()}"
    assert (
        should_remove_legacy_wheel_scratch_dir(name=dead, created=_NOW - _FRESH, now=_NOW) is True
    )
    assert (
        should_remove_legacy_wheel_scratch_dir(name=live, created=_NOW - _FRESH, now=_NOW) is False
    )
    assert (
        should_remove_legacy_wheel_scratch_dir(name=live, created=_NOW - _PAST_LIMIT, now=_NOW)
        is True
    )
    for name in ("dist-e2e-wheels", "dist-e2e-abc", "dist-e2e-", "dist", ""):
        assert (
            should_remove_legacy_wheel_scratch_dir(name=name, created=_NOW - _PAST_LIMIT, now=_NOW)
            is False
        ), name


@pytest.mark.parametrize("test_body_fails", [False, True], ids=["test_passes", "test_fails"])
def test_worker_image_wheel_tempdir_is_gone_before_yield_and_image_is_removed_at_teardown(
    monkeypatch: pytest.MonkeyPatch,
    test_body_fails: bool,
) -> None:
    """The wheel directory ends before test execution, and image teardown
    runs whether the test body passes or fails."""
    from containerspec import ImageSpec

    from . import conftest as e2e_conftest

    wheel_dirs: list[Path] = []

    def build_wheel(out_dir: Path) -> Path:
        wheel_dirs.append(out_dir)
        wheel = out_dir / "taskq_py-0.0.0-py3-none-any.whl"
        wheel.write_bytes(b"wheel bytes")
        return wheel

    built = SimpleNamespace(tag="taskq-e2e-worker-r123:sha-test")

    async def build_image(*args: object, **kwargs: object) -> SimpleNamespace:
        return built

    removed_tags: list[str] = []
    monkeypatch.setattr(e2e_conftest, "_build_wheel", build_wheel)
    monkeypatch.setattr(ImageSpec, "build", build_image)
    monkeypatch.setattr(e2e_conftest, "remove_e2e_image", removed_tags.append)
    existing_repo_artifacts = set(e2e_conftest._REPO_ROOT.glob("dist-e2e-*"))

    fixture = cast(_FixtureWithWrapped, e2e_conftest.e2e_worker_image).__wrapped__()
    assert next(fixture) is built
    assert len(wheel_dirs) == 1
    assert not wheel_dirs[0].exists()
    assert set(e2e_conftest._REPO_ROOT.glob("dist-e2e-*")) == existing_repo_artifacts

    if test_body_fails:
        with pytest.raises(RuntimeError, match="test body failed"):
            fixture.throw(RuntimeError("test body failed"))
    else:
        with pytest.raises(StopIteration):
            next(fixture)
    assert removed_tags == [built.tag]


def test_worker_image_hash_tracks_wheel_bytes_not_tempdir_location(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Identical wheels in fresh tempdirs reuse one image identity; changed
    bytes invalidate it, which is the contract behind BuildKit layer reuse."""
    from containerspec import ImageSpec

    from . import conftest as e2e_conftest

    builds = 0

    def build_wheel(out_dir: Path) -> Path:
        nonlocal builds
        builds += 1
        wheel = out_dir / "taskq_py-0.0.0-py3-none-any.whl"
        wheel.write_bytes(b"changed wheel" if builds == 3 else b"same wheel")
        return wheel

    content_hashes: list[str] = []

    async def build_image(spec: ImageSpec, *args: object, **kwargs: object) -> SimpleNamespace:
        content_hashes.append(spec.content_hash())
        return SimpleNamespace(tag="taskq-e2e-worker-r123:sha-test")

    monkeypatch.setattr(e2e_conftest, "_build_wheel", build_wheel)
    monkeypatch.setattr(ImageSpec, "build", build_image)
    monkeypatch.setattr(e2e_conftest, "remove_e2e_image", lambda _tag: True)

    for _ in range(3):
        fixture = cast(_FixtureWithWrapped, e2e_conftest.e2e_worker_image).__wrapped__()
        next(fixture)
        with pytest.raises(StopIteration):
            next(fixture)

    assert content_hashes[0] == content_hashes[1]
    assert content_hashes[2] != content_hashes[0]


def test_worker_image_wheel_tempdir_is_removed_when_image_build_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed image build cannot strand the wheel's temporary directory."""
    from containerspec import ImageSpec

    from . import conftest as e2e_conftest

    wheel_dirs: list[Path] = []

    def build_wheel(out_dir: Path) -> Path:
        wheel_dirs.append(out_dir)
        wheel = out_dir / "taskq_py-0.0.0-py3-none-any.whl"
        wheel.write_bytes(b"wheel bytes")
        return wheel

    async def fail_image_build(*args: object, **kwargs: object) -> SimpleNamespace:
        raise RuntimeError("image build failed")

    monkeypatch.setattr(e2e_conftest, "_build_wheel", build_wheel)
    monkeypatch.setattr(ImageSpec, "build", fail_image_build)

    fixture = cast(_FixtureWithWrapped, e2e_conftest.e2e_worker_image).__wrapped__()
    with pytest.raises(RuntimeError, match="image build failed"):
        next(fixture)

    assert len(wheel_dirs) == 1
    assert not wheel_dirs[0].exists()


def test_remove_e2e_image_warns_and_returns_false_on_docker_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Best-effort teardown removal surfaces a Docker failure via RuntimeWarning
    so pytest reports it under ``-q`` without failing the session."""
    import docker.errors

    tag = f"{WORKER_IMAGE_PREFIX}-r123:sha-test"

    def fail_remove(_tag: str) -> None:
        raise docker.errors.DockerException("image is still referenced")

    client = SimpleNamespace(images=SimpleNamespace(remove=fail_remove))
    monkeypatch.setattr("docker.from_env", lambda: client)

    with pytest.warns(
        RuntimeWarning,
        match=r"event=e2e-image-removal-failed tag=taskq-e2e-worker-r123:sha-test",
    ):
        assert remove_e2e_image(tag) is False


def test_manual_cleanup_removes_legacy_artifacts_without_touching_live_owner(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Manual cleanup reaches the legacy cache and dead scratch directory and
    exits 0 on a clean estate, while a live owner's directory and unrelated
    names survive."""
    monkeypatch.setattr(sys, "path", sys.path.copy())
    from scripts import clean_e2e as clean_command

    from . import _image_hygiene as hygiene

    cache = tmp_path / "dist-e2e-wheels"
    cache.mkdir()
    (cache / "cached.whl").write_bytes(b"old wheel")
    dead_scratch = tmp_path / f"dist-e2e-{_dead_pid()}"
    dead_scratch.mkdir()
    live_scratch = tmp_path / f"dist-e2e-{os.getpid()}"
    live_scratch.mkdir()
    unrelated = tmp_path / "dist-e2e-notes"
    unrelated.mkdir()

    client = SimpleNamespace(images=SimpleNamespace(list=lambda: []))
    monkeypatch.setattr(hygiene, "_REPO_ROOT", tmp_path)
    monkeypatch.setattr(hygiene, "LEGACY_WHEEL_CACHE_DIR", cache)
    monkeypatch.setattr(hygiene, "cleanup_stale_testcontainers", lambda: None)
    monkeypatch.setattr("docker.from_env", lambda: client)

    assert clean_command.main() == 0

    assert not cache.exists()
    assert not dead_scratch.exists()
    assert live_scratch.is_dir()
    assert unrelated.is_dir()


def test_clean_e2e_command_returns_nonzero_when_docker_is_unavailable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unreachable Docker daemon must not make an incomplete clean succeed."""
    import docker.errors

    monkeypatch.setattr(sys, "path", sys.path.copy())
    from scripts import clean_e2e as clean_command

    from . import _image_hygiene as hygiene

    cache = tmp_path / "dist-e2e-wheels"
    cache.mkdir()
    (cache / "cached.whl").write_bytes(b"old wheel")
    monkeypatch.setattr(hygiene, "_REPO_ROOT", tmp_path)
    monkeypatch.setattr(hygiene, "LEGACY_WHEEL_CACHE_DIR", cache)
    monkeypatch.setattr(hygiene, "cleanup_stale_testcontainers", lambda: None)

    def unavailable() -> object:
        raise docker.errors.DockerException("daemon unavailable")

    monkeypatch.setattr("docker.from_env", unavailable)

    assert clean_command.main() != 0
    assert not cache.exists(), "filesystem cleanup should still run after the Docker failure"


def test_clean_e2e_command_returns_nonzero_when_image_listing_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed image listing is not an empty, successfully cleaned estate."""
    import docker.errors

    monkeypatch.setattr(sys, "path", sys.path.copy())
    from scripts import clean_e2e as clean_command

    from . import _image_hygiene as hygiene

    cache = tmp_path / "dist-e2e-wheels"
    cache.mkdir()
    (cache / "cached.whl").write_bytes(b"old wheel")

    class UnreadableImages:
        def list(self) -> list[object]:
            raise docker.errors.DockerException("image listing failed")

    client = SimpleNamespace(images=UnreadableImages())
    monkeypatch.setattr(hygiene, "_REPO_ROOT", tmp_path)
    monkeypatch.setattr(hygiene, "LEGACY_WHEEL_CACHE_DIR", cache)
    monkeypatch.setattr(hygiene, "cleanup_stale_testcontainers", lambda: None)
    monkeypatch.setattr("docker.from_env", lambda: client)

    assert clean_command.main() != 0
    assert not cache.exists(), "filesystem cleanup should still run after the listing failure"


def test_clean_e2e_command_returns_nonzero_when_image_removal_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A refused image removal must not be reported as a successful clean."""
    import docker.errors

    monkeypatch.setattr(sys, "path", sys.path.copy())
    from scripts import clean_e2e as clean_command

    from . import _image_hygiene as hygiene

    image = SimpleNamespace(attrs={}, tags=[f"{WORKER_IMAGE_PREFIX}:sha-old"])

    def fail_remove(_tag: str) -> None:
        raise docker.errors.DockerException("image is still referenced")

    client = SimpleNamespace(images=SimpleNamespace(list=lambda: [image], remove=fail_remove))
    monkeypatch.setattr(hygiene, "_REPO_ROOT", tmp_path)
    monkeypatch.setattr(hygiene, "LEGACY_WHEEL_CACHE_DIR", tmp_path / "dist-e2e-wheels")
    monkeypatch.setattr(hygiene, "cleanup_stale_testcontainers", lambda: None)
    monkeypatch.setattr("docker.from_env", lambda: client)

    assert clean_command.main() != 0


def test_clean_e2e_command_returns_nonzero_when_legacy_cleanup_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reported removal failure must not make the cleanup command succeed."""
    # The script bootstraps its import root; keep that process-global edit scoped.
    monkeypatch.setattr(sys, "path", sys.path.copy())
    from scripts import clean_e2e as clean_command

    from . import _image_hygiene as hygiene

    cache = tmp_path / "dist-e2e-wheels"
    cache.mkdir()
    (cache / "cached.whl").write_bytes(b"old wheel")
    client = SimpleNamespace(images=SimpleNamespace(list=lambda: []))
    monkeypatch.setattr(hygiene, "_REPO_ROOT", tmp_path)
    monkeypatch.setattr(hygiene, "LEGACY_WHEEL_CACHE_DIR", cache)
    monkeypatch.setattr(hygiene, "cleanup_stale_testcontainers", lambda: None)
    monkeypatch.setattr("docker.from_env", lambda: client)

    def fail_remove(path: Path) -> None:
        raise PermissionError(f"permission denied: {path}")

    patch_ns(monkeypatch, hygiene, "shutil", rmtree=fail_remove)

    assert clean_command.main() != 0
    assert cache.is_dir()


def test_clean_e2e_command_returns_nonzero_when_scratch_dir_inspection_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An OSError inspecting a legacy scratch dir must fail the cleanup command."""
    monkeypatch.setattr(sys, "path", sys.path.copy())
    from scripts import clean_e2e as clean_command

    from . import _image_hygiene as hygiene

    dead_scratch = tmp_path / f"dist-e2e-{_dead_pid()}"
    dead_scratch.mkdir()
    client = SimpleNamespace(images=SimpleNamespace(list=lambda: []))
    monkeypatch.setattr(hygiene, "_REPO_ROOT", tmp_path)
    monkeypatch.setattr(hygiene, "LEGACY_WHEEL_CACHE_DIR", tmp_path / "dist-e2e-wheels")
    monkeypatch.setattr(hygiene, "cleanup_stale_testcontainers", lambda: None)
    monkeypatch.setattr("docker.from_env", lambda: client)

    def fail_mtime(path: Path) -> datetime:
        raise OSError(f"stat failed: {path}")

    monkeypatch.setattr(hygiene, "_mtime_as_datetime", fail_mtime)

    assert clean_command.main() != 0
    assert dead_scratch.is_dir()


def test_clean_e2e_command_returns_nonzero_when_scratch_dir_removal_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An OSError removing a dead-owner legacy scratch dir must fail the cleanup command."""
    monkeypatch.setattr(sys, "path", sys.path.copy())
    from scripts import clean_e2e as clean_command

    from . import _image_hygiene as hygiene

    dead_scratch = tmp_path / f"dist-e2e-{_dead_pid()}"
    dead_scratch.mkdir()
    client = SimpleNamespace(images=SimpleNamespace(list=lambda: []))
    monkeypatch.setattr(hygiene, "_REPO_ROOT", tmp_path)
    monkeypatch.setattr(hygiene, "LEGACY_WHEEL_CACHE_DIR", tmp_path / "dist-e2e-wheels")
    monkeypatch.setattr(hygiene, "cleanup_stale_testcontainers", lambda: None)
    monkeypatch.setattr("docker.from_env", lambda: client)

    def fail_remove(path: Path) -> None:
        raise PermissionError(f"permission denied: {path}")

    patch_ns(monkeypatch, hygiene, "shutil", rmtree=fail_remove)

    assert clean_command.main() != 0
    assert dead_scratch.is_dir()
