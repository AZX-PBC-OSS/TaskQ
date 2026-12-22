"""Behavioural tests for the benchmark runner's baseline save gate.

``benchmarks/run_bench.py --save-baseline`` is the only writer of the
canonical regression-gate reference, so its validation gate is real
behaviour, not plumbing: a missing commit identity, a dirty tree, a partial
``--only`` run, a bench whose variant stopped being output-identical, or an
A-side sample spread too wide to compare medians against must each refuse
the save with a named reason, writing no baseline file, while a clean full run writes
both the canonical baseline and its versioned copy.

Baseline validation and write cases drive the runner's decision seams on
synthetic result documents; the Git metadata case uses real temporary
repositories. No benchmark executes, so nothing here asserts on wall-clock
timings.
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from typing import Any

import pytest
from benchmarks.run_bench import (
    BENCH_GROUP_NAMES,
    baseline_rejection_reasons,
    git_metadata,
    save_baseline,
    validate_baseline_doc,
)


def _doc(**overrides: Any) -> dict[str, Any]:
    """A clean, full, low-spread synthetic result document."""
    doc: dict[str, Any] = {
        "schema": 1,
        "timestamp": "2026-12-22T00:00:00+00:00",
        "git_sha": "0123456789abcdef0123456789abcdef01234567",
        "git_dirty": False,
        "python_version": "3.14.0",
        "platform": "test-platform",
        "cpu_brand": "test-cpu",
        "results": [
            {
                "name": "bench_a",
                "a_ns": 1000.0,
                "b_ns": 900.0,
                "speedup": 1.11,
                "correct": True,
                "a_spread": 0.05,
                "note": "",
            },
            {
                "name": "bench_b",
                "a_ns": 2000.0,
                "b_ns": 1800.0,
                "speedup": 1.11,
                "correct": True,
                "a_spread": 0.10,
                "note": "",
            },
        ],
        "stall_probes": [],
    }
    doc.update(overrides)
    return doc


def _row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "name": "bench_extra",
        "a_ns": 1500.0,
        "b_ns": 1400.0,
        "speedup": 1.07,
        "correct": True,
        "a_spread": 0.04,
        "note": "",
    }
    row.update(overrides)
    return row


def test_a_clean_full_run_is_baseline_material() -> None:
    """A clean, correct, low-spread document raises no refusal reasons."""
    assert validate_baseline_doc(_doc()) == []
    assert baseline_rejection_reasons(_doc(), "") == []
    assert baseline_rejection_reasons(_doc(), ",".join(BENCH_GROUP_NAMES)) == []


def test_a_dirty_tree_is_refused() -> None:
    """The baseline records the sha it measures, so a dirty tree cannot save."""
    reasons = validate_baseline_doc(_doc(git_dirty=True))
    assert len(reasons) == 1
    assert "dirty" in reasons[0]


def test_a_run_without_a_commit_sha_is_refused() -> None:
    """A source archive has no commit identity to attribute the baseline to."""
    reasons = validate_baseline_doc(_doc(git_sha=""))
    assert len(reasons) == 1
    assert "sha" in reasons[0]
    assert "git" in reasons[0].lower()


def _git(repo: Path, *args: str) -> str:
    env = os.environ.copy()
    env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)
    for name in ("GIT_DIR", "GIT_WORK_TREE", "GIT_CONFIG_COUNT", "GIT_CONFIG_PARAMETERS"):
        env.pop(name, None)
    completed = subprocess.run(  # noqa: S603  # Why: fixed Git argv against a test-owned temporary repository.
        ["git", "-C", str(repo), *args],  # noqa: S607  # Why: the benchmark's own Git executable is the tool under test.
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
        env=env,
    )
    return completed.stdout.strip()


def _init_git_repo(repo: Path) -> str:
    """Create one committed temporary repository and return its HEAD sha."""
    repo.mkdir()
    _git(repo, "init", "--quiet")
    _git(repo, "config", "user.email", "benchmarks@example.invalid")
    _git(repo, "config", "user.name", "Benchmark Fixture")
    (repo / "tracked.txt").write_text(repo.name, encoding="utf-8")
    _git(repo, "add", "tracked.txt")
    _git(repo, "commit", "--quiet", "-m", "fixture")
    return _git(repo, "rev-parse", "HEAD")


def test_git_metadata_describes_the_benchmark_checkout_not_the_callers_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Invoking the script from another repo must not borrow that repo's sha."""
    benchmark_repo = tmp_path / "benchmark-checkout"
    caller_repo = tmp_path / "caller-checkout"
    for repo in (benchmark_repo, caller_repo):
        _init_git_repo(repo)
    expected_sha = _git(benchmark_repo, "rev-parse", "HEAD")
    monkeypatch.setattr("benchmarks.run_bench._BENCH_DIR", benchmark_repo)
    monkeypatch.chdir(caller_repo)

    sha, dirty = git_metadata()

    assert sha == expected_sha
    assert dirty is False


def test_git_metadata_detects_uncommitted_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Uncommitted content makes the measured checkout dirty."""
    repo = tmp_path / "dirty-checkout"
    expected_sha = _init_git_repo(repo)
    (repo / "tracked.txt").write_text("changed after commit", encoding="utf-8")
    monkeypatch.setattr("benchmarks.run_bench._BENCH_DIR", repo)

    sha, dirty = git_metadata()

    assert sha == expected_sha
    assert dirty is True


def test_git_metadata_treats_a_failed_status_check_as_dirty(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A readable HEAD cannot prove cleanliness when Git status fails."""
    repo = tmp_path / "unreadable-index-checkout"
    expected_sha = _init_git_repo(repo)
    (repo / ".git" / "index").write_bytes(b"bad-index")
    monkeypatch.setattr("benchmarks.run_bench._BENCH_DIR", repo)

    sha, dirty = git_metadata()

    assert sha == expected_sha
    assert dirty is True


def test_a_run_with_no_results_is_refused() -> None:
    """An empty result list is not a baseline: the gate would compare nothing."""
    reasons = validate_baseline_doc(_doc(results=[]))
    assert len(reasons) == 1
    assert "no results" in reasons[0]


def test_an_incorrect_bench_is_refused_and_named() -> None:
    """A variant that stopped being output-identical never becomes the reference."""
    doc = _doc(results=[_row(name="bench_a", correct=False), _row(name="bench_b")])
    reasons = validate_baseline_doc(doc)
    assert len(reasons) == 1
    assert "bench_a" in reasons[0]
    assert "correct" in reasons[0]


@pytest.mark.parametrize(
    "spread",
    [None, "12%", {"ratio": 12}, True],
    ids=["missing", "string", "object", "bool"],
)
def test_a_row_without_a_numeric_spread_is_refused_and_named(spread: Any) -> None:
    """The spread bound only works when every row carries the number."""
    doc = _doc(results=[_row(name="bench_a", a_spread=spread), _row(name="bench_b")])
    reasons = validate_baseline_doc(doc)
    assert len(reasons) == 1
    assert "bench_a" in reasons[0]
    assert "a_spread" in reasons[0]


def test_a_wide_a_side_spread_is_refused_with_the_bound_named() -> None:
    """Medians this unstable cannot serve as the gate's comparison reference."""
    doc = _doc(results=[_row(name="bench_a", a_spread=2.35), _row(name="bench_b")])
    reasons = validate_baseline_doc(doc)
    assert len(reasons) == 1
    assert "bench_a" in reasons[0]
    assert "235%" in reasons[0]
    assert "50%" in reasons[0]


def test_every_offending_row_is_reported_not_just_the_first() -> None:
    """One refusal reason per defect: the operator sees the whole repair list."""
    doc = _doc(
        git_dirty=True,
        results=[
            _row(name="bench_a", correct=False),
            _row(name="bench_b", a_spread=None),
            _row(name="bench_c", a_spread=0.9),
        ],
    )
    reasons = validate_baseline_doc(doc)
    assert len(reasons) == 4
    assert any("dirty" in reason for reason in reasons)
    assert any("bench_a" in reason for reason in reasons)
    assert any("bench_b" in reason for reason in reasons)
    assert any("bench_c" in reason for reason in reasons)


def test_a_partial_only_run_is_refused_even_when_the_doc_is_clean() -> None:
    """A subset run would silently drop benches out of the gate's coverage."""
    reasons = baseline_rejection_reasons(_doc(), "di,jsonb")
    assert len(reasons) == 1
    assert "--only di,jsonb" in reasons[0]
    assert "subset" in reasons[0]


def test_save_refusal_writes_no_baseline_and_names_the_reasons(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A refused save exits 2, writes neither baseline file, and says why."""
    doc = _doc(git_dirty=True)

    exit_code = save_baseline(doc, "", results_dir=tmp_path, announce=True)

    assert exit_code == 2
    stderr = capsys.readouterr().err
    assert "refusing to save the canonical baseline" in stderr
    assert "dirty" in stderr
    assert not (tmp_path / "baseline.json").exists()
    assert not list(tmp_path.glob("baseline-*.json"))


def test_save_acceptance_writes_the_canonical_and_versioned_copies(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A clean full run saves both baseline files with the run's content."""
    doc = _doc()

    exit_code = save_baseline(doc, "", results_dir=tmp_path, announce=True)

    assert exit_code == 0
    canonical = tmp_path / "baseline.json"
    assert canonical.is_file()
    versioned = list(tmp_path.glob("baseline-py*-0123456.json"))
    assert len(versioned) == 1, "the versioned copy is named after the run's sha"
    for path in [canonical, *versioned]:
        assert json.loads(path.read_text(encoding="utf-8")) == doc
    assert "baseline.json" in capsys.readouterr().out
