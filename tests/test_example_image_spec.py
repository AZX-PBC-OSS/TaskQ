"""Hermetic unit tests for ``benchmarks/example_image_spec.py`` staging and retention.

Verifies ``.dockerignore`` context filtering (including sibling worktrees,
vendored wheels, e2e wheel caches, and coverage artifacts), content-digest
invariance when ignored artifacts change, bounded sibling retention, honest
pruning error handling, and chained filesystem errors during context staging.

Runs without Docker or the optional ``e2e`` dependency group.
"""

from __future__ import annotations

import os
import shutil
from pathlib import Path

import benchmarks.example_image_spec as spec_mod
import pytest
from benchmarks.example_image_spec import (
    MAX_RETAINED_CONTEXTS,
    prune_staged_contexts,
    stage_context,
    stale_staged_contexts,
)

from tests._ns_patch import patch_ns

_REPO_ROOT = Path(__file__).resolve().parents[1]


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


def test_stage_context_excludes_local_artifacts_and_bounds_cache(tmp_path: Path) -> None:
    """Ignored local directories and files neither enter the staged context nor
    change its digest, and stale sibling digest directories are pruned to the cap."""
    repo = tmp_path / "repo"
    repo.mkdir()
    shutil.copy2(_REPO_ROOT / ".dockerignore", repo / ".dockerignore")
    (repo / "pyproject.toml").write_text('[project]\nname = "demo"\n', encoding="utf-8")

    ignored_dirs = (
        ".shipwright",
        ".hypothesis",
        ".github",
        ".measurements",
        ".worktrees",
        "vendor",
        "dist-e2e-wheels",
        "dist-e2e-99999",
        "htmlcov",
    )
    for ignored_dir in ignored_dirs:
        target_dir = repo / ignored_dir
        target_dir.mkdir()
        (target_dir / "artifact.txt").write_text("initial", encoding="utf-8")

    ignored_files = (".coverage", ".coverage.worker0", "coverage.xml")
    for ignored_file in ignored_files:
        (repo / ignored_file).write_text("coverage-initial", encoding="utf-8")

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
    for ignored_dir in ignored_dirs:
        assert not (staged_first / ignored_dir).exists(), ignored_dir
    for ignored_file in ignored_files:
        assert not (staged_first / ignored_file).exists(), ignored_file

    # Mutating ignored local artifacts must keep the staged digest path unchanged.
    for ignored_dir in (".shipwright", ".worktrees", "vendor", "dist-e2e-wheels", "dist-e2e-99999"):
        (repo / ignored_dir / "artifact.txt").write_text("updated-bytes", encoding="utf-8")
    (repo / ".coverage").write_text("coverage-updated", encoding="utf-8")
    (repo / ".coverage.worker0").write_text("coverage-worker-updated", encoding="utf-8")
    (repo / "coverage.xml").write_text("<coverage version='2'/>", encoding="utf-8")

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


def test_prune_staged_contexts_reports_deletion_failures_without_counting_them(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A real ``OSError`` during sibling deletion must not increment the removed
    count and must emit a warning to stderr (keeping stdout clean for the tag)."""
    example_cache = tmp_path / "example"
    example_cache.mkdir()
    keep = "0000000000000004"
    stale = "0000000000000001"
    for idx, name in enumerate((stale, "0000000000000002", "0000000000000003", keep)):
        entry = example_cache / name
        entry.mkdir()
        mtime = 1_700_000_000.0 + idx * 100.0
        os.utime(entry, (mtime, mtime))

    def fail_rmtree(path: Path) -> None:
        raise PermissionError(f"permission denied: {path}")

    patch_ns(monkeypatch, spec_mod, "shutil", rmtree=fail_rmtree)

    removed = prune_staged_contexts(example_cache, keep_digest=keep, max_retained=3)
    captured = capsys.readouterr()

    assert removed == 0
    assert (example_cache / stale).is_dir()
    assert captured.out == ""
    assert "event=example-context-prune-failed" in captured.err
    assert stale in captured.err
    assert "PermissionError" in captured.err


def test_prune_staged_contexts_ignores_concurrently_vanished_sibling(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A stale sibling removed concurrently before ``rmtree`` runs is neither
    counted as removed nor logged as a failure."""
    example_cache = tmp_path / "example"
    example_cache.mkdir()
    keep = "0000000000000004"
    stale = "0000000000000001"
    for idx, name in enumerate((stale, "0000000000000002", "0000000000000003", keep)):
        entry = example_cache / name
        entry.mkdir()
        mtime = 1_700_000_000.0 + idx * 100.0
        os.utime(entry, (mtime, mtime))

    def vanish_rmtree(path: Path) -> None:
        raise FileNotFoundError(str(path))

    patch_ns(monkeypatch, spec_mod, "shutil", rmtree=vanish_rmtree)

    removed = prune_staged_contexts(example_cache, keep_digest=keep, max_retained=3)
    captured = capsys.readouterr()

    assert removed == 0
    assert captured.out == ""
    assert captured.err == ""


def test_stage_context_chains_oserror_when_publish_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When ``os.replace`` fails for a non-race reason (disk/permission error)
    and the target does not exist, ``stage_context`` chains the original
    ``OSError`` onto its ``RuntimeError``."""
    repo = tmp_path / "repo"
    repo.mkdir()
    shutil.copy2(_REPO_ROOT / ".dockerignore", repo / ".dockerignore")
    (repo / "pyproject.toml").write_text('[project]\nname = "demo"\n', encoding="utf-8")

    cache_root = tmp_path / "cache"
    root_cause = PermissionError("read-only cache directory")

    def fail_replace(_src: Path, _dst: Path) -> None:
        raise root_cause

    patch_ns(monkeypatch, spec_mod, "os", replace=fail_replace)

    with pytest.raises(RuntimeError, match="failed to stage build context") as exc_info:
        stage_context(repo_root=repo, cache_root=cache_root)
    assert exc_info.value.__cause__ is root_cause
