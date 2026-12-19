"""Behavioural tests for the examples image content hash and tag.

The spec hands its build context to containerspec, which hashes the copied
content and applies the root ``.dockerignore`` directly. These tests pin the
observable contract that follows: two checkouts with identical included files
but different ignored artifact bytes share one content hash and tag, while a
change to an included file re-mints both.

The spec needs the optional ``e2e`` dependency group (containerspec); without
it the module skips so the default CI legs stay green, and it runs under
``--fail-on-skip`` in CI's ``e2e`` lane where ``containerspec`` is installed.
No Docker is required: ``content_hash()`` and ``tag()`` are pure.
"""

from __future__ import annotations

import shlex
from pathlib import Path

import pytest

pytest.importorskip("containerspec", reason="requires the e2e dependency group")

from benchmarks.example_image_spec import (
    IMAGE_REPOSITORY,
    example_image_spec,
)  # Why: importorskip guard must precede.

_REPOSITORY_ROOT = Path(__file__).resolve().parents[1]


def _write_repo(root: Path, *, ignored_artifact: str, included_source: str = "VALUE = 1\n") -> Path:
    """Create a minimal checkout with one included and one ignored file."""
    root.mkdir()
    (root / ".dockerignore").write_text("ignored/\n", encoding="utf-8")
    (root / "pyproject.toml").write_text('[project]\nname = "demo"\n', encoding="utf-8")
    (root / "uv.lock").write_text("version = 1\n", encoding="utf-8")
    (root / "src").mkdir()
    (root / "src" / "demo.py").write_text(included_source, encoding="utf-8")
    (root / "ignored").mkdir()
    (root / "ignored" / "artifact.txt").write_text(ignored_artifact, encoding="utf-8")
    return root


def test_ignored_artifacts_and_checkout_location_do_not_change_hash_or_tag(tmp_path: Path) -> None:
    """Identical included trees hash the same regardless of where they live or
    what the ignored artifacts contain."""
    first = example_image_spec(_write_repo(tmp_path / "first", ignored_artifact="first bytes"))
    second = example_image_spec(_write_repo(tmp_path / "second", ignored_artifact="second bytes"))

    assert first.content_hash() == second.content_hash()
    assert first.tag(IMAGE_REPOSITORY) == second.tag(IMAGE_REPOSITORY)


def test_repository_ignore_rules_cover_local_secrets_and_artifacts(tmp_path: Path) -> None:
    """The checkout's actual ignore rules keep secret-bearing dotfiles and
    generated artifacts out of the image's content identity."""
    repo = _write_repo(tmp_path / "repo", ignored_artifact="unused")
    (repo / ".dockerignore").write_text(
        (_REPOSITORY_ROOT / ".dockerignore").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    ignored_files = (
        ".env",
        ".env.production",
        ".coverage",
        ".coverage.worker0",
        ".shipwright/local.md",
        ".worktrees/other/local.txt",
        "dist-e2e-wheels/cached.whl",
        "htmlcov/index.html",
        "vendor/private.txt",
        "src/pkg/__pycache__/demo.cpython-314.pyc",
        "examples/__pycache__/worker.cpython-314.pyc",
    )
    for relative in ignored_files:
        path = repo / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("before", encoding="utf-8")
    before = example_image_spec(repo)

    for relative in ignored_files:
        (repo / relative).write_text("after", encoding="utf-8")
    after = example_image_spec(repo)

    assert after.content_hash() == before.content_hash()
    assert after.tag(IMAGE_REPOSITORY) == before.tag(IMAGE_REPOSITORY)


@pytest.mark.parametrize(
    "relative_path",
    ["src/demo.py", "examples/worker.py"],
    ids=["src", "examples"],
)
def test_included_file_change_invalidates_hash_and_tag(tmp_path: Path, relative_path: str) -> None:
    """Editing a file the repository ``.dockerignore`` does not exclude
    re-mints both the content hash and the tag, so a rebuilt image can never
    serve stale package or example source."""
    repo = _write_repo(tmp_path / "repo", ignored_artifact="ignored")
    (repo / ".dockerignore").write_text(
        (_REPOSITORY_ROOT / ".dockerignore").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    (repo / "examples").mkdir()
    (repo / "examples" / "worker.py").write_text("VALUE = 1\n", encoding="utf-8")
    before = example_image_spec(repo)

    (repo / relative_path).write_text("VALUE = 2\n", encoding="utf-8")
    after = example_image_spec(repo)

    assert after.content_hash() != before.content_hash()
    assert after.tag(IMAGE_REPOSITORY) != before.tag(IMAGE_REPOSITORY)


def test_dockerfile_rendering_pins_the_uv_installer(tmp_path: Path) -> None:
    """The rendered example Dockerfile pins the uv installer to the expected release."""
    repo = _write_repo(tmp_path / "repo", ignored_artifact="unused")

    dockerfile = example_image_spec(repo).to_dockerfile(buildkit=False)

    assert 'RUN ["pip", "install", "--no-cache-dir", "uv==0.13.17"]' in dockerfile


@pytest.mark.parametrize("buildkit", [True, False], ids=["buildkit", "classic"])
def test_dockerfile_rendering_hardens_user_and_retains_uv_cache_cleanup(
    tmp_path: Path, buildkit: bool
) -> None:
    """The rendered Dockerfile mirrors ``examples/Dockerfile``'s hardened
    ``taskq`` account (``--no-create-home``, ``/app`` home,
    ``/usr/sbin/nologin`` shell) and keeps the single-stage uv cache cleanup
    inline: on a classic (non-BuildKit) Docker build a cache mount would be
    unsupported and would leave ``/root/.cache/uv`` inside the layer."""
    repo = _write_repo(tmp_path / "repo", ignored_artifact="unused")
    dockerfile = example_image_spec(repo).to_dockerfile(buildkit=buildkit)

    useradd_line = next(line for line in dockerfile.splitlines() if "useradd" in line)
    tokens = list(shlex.shlex(useradd_line, posix=True, punctuation_chars=True))
    useradd_command = tokens[tokens.index("useradd") :]
    useradd_command = useradd_command[: useradd_command.index(";")]
    for option, value in (
        ("-u", "1000"),
        ("-g", "1000"),
        ("-d", "/app"),
        ("-s", "/usr/sbin/nologin"),
    ):
        assert useradd_command[useradd_command.index(option) + 1] == value, useradd_line
    assert "-M" in useradd_command, useradd_line
    assert useradd_command[-1] == "taskq", useradd_line

    uv_sync_line = next(
        line for line in dockerfile.splitlines() if line.startswith("RUN ") and "uv sync " in line
    )
    assert "&& rm -rf /root/.cache/uv" in uv_sync_line, uv_sync_line
    assert "--mount=" not in uv_sync_line, uv_sync_line
    if not buildkit:
        assert "--mount=" not in dockerfile
